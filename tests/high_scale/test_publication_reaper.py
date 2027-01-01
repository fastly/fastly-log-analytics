from __future__ import annotations

import json
import os
import threading
import time
from unittest.mock import MagicMock

import psycopg
import pytest
from psycopg_pool import ConnectionPool

from backend.core.clickhouse.constants import ClickHouseError
from backend.core.metadata import pg_pool
from backend.high_scale import publication_reaper
from backend.high_scale.archive import (
    BatchManifest,
    ClickHousePublication,
    HighScaleBatch,
    InMemoryBatchManifestStore,
    PublicationStatus,
)
from backend.high_scale.archive.clickhouse_batch import SupersededPublication, publication_batch_uuid
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
from backend.high_scale.postgres_control import SCHEMA_DDL, HighScaleDeletionSweeper, PostgresControlPlane
from backend.high_scale.postgres_control.control_plane import (
    COMMITTED_MANIFEST_INDEX,
    COMMITTED_MANIFEST_INDEX_LOCK_KEY,
    SCHEMA_LOCK_KEY,
)
from backend.high_scale.publication_reaper import PublicationReaper, clickhouse_visible_receipts, publication_batch_id
from tests._helpers.pg_pool_fakes import install_fake_pg_pool


def _no_receipts(_service_id: str, _batch_uuids: frozenset[str]) -> set[str]:
    return set()


_ARCHIVE_INSERT_SQL = (
    "INSERT INTO high_scale_archive_manifests (manifest_id, service_id, domain, source_key, source_checksum, "
    "source_size, artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
    "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
    "deletion_authorization_deadline, archive_epoch, owner_epoch, state, created_at) VALUES "
    "(%s, %s, %s, 'raw/k', 'c', 1, %s, 'c', 1, 1, 1, 'd', 'v', 'v', clock_timestamp(), clock_timestamp(), "
    "clock_timestamp(), clock_timestamp(), 0, 1, %s, clock_timestamp() - make_interval(secs => %s))"
)


def _session(*, autocommit: bool = True) -> psycopg.Connection:
    """A connection outside the pool, standing in for another pod."""
    return psycopg.connect(os.environ["METADATA_DSN"], autocommit=autocommit)


def _committed_index(control: PostgresControlPlane) -> tuple[bool, bool] | None:
    """``(valid, unique)`` of the committed-manifest index, or None when it does not exist."""
    with control.transaction(read_only=True) as connection:
        row = connection.execute(
            "SELECT indisvalid, indisunique FROM pg_index WHERE indexrelid = to_regclass(%s)",
            (COMMITTED_MANIFEST_INDEX,),
        ).fetchone()
    return None if row is None else (bool(row[0]), bool(row[1]))


def _drop_committed_index(control: PostgresControlPlane) -> None:
    with control.transaction() as connection:
        connection.execute(f"DROP INDEX IF EXISTS {COMMITTED_MANIFEST_INDEX}")


def _wait_for_index_build_to_wait_on_a_lock(build_done: threading.Event | None = None) -> None:
    deadline = time.monotonic() + 10
    with _session() as observer:
        while time.monotonic() < deadline:
            if observer.execute(
                "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                "AND state = 'active' AND query LIKE 'CREATE INDEX CONCURRENTLY%' AND wait_event_type = 'Lock'"
            ).fetchone():
                return
            if build_done is not None and build_done.is_set():
                raise AssertionError("the concurrent index build exited before waiting on the open writer")
            time.sleep(0.05)
    raise AssertionError("the concurrent index build never reached its wait for the open writer")


class _Seed:
    def __init__(self, control: PostgresControlPlane, sid: str) -> None:
        self.control, self.sid = control, sid

    def archive(
        self,
        manifest_id: str,
        domain: str,
        *,
        state: str = "manifest_committed",
        age_hours: float = 2,
        connection: psycopg.Connection | None = None,
    ) -> None:
        params = (manifest_id, self.sid, domain, f"s3://a/{manifest_id}.parquet", state, age_hours * 3600)
        if connection is not None:
            connection.execute(_ARCHIVE_INSERT_SQL, params)
            return
        with self.control.transaction() as pooled:
            pooled.execute(_ARCHIVE_INSERT_SQL, params)

    def source(
        self, manifest_id: str, key: str, *, status: str, owner_manifest: str | None, domain: str = "request"
    ) -> None:
        with self.control.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_archive_manifest_sources (manifest_id, source_key, source_checksum, source_size, "
                "row_start, row_count, deletion_deadline) VALUES (%s, %s, 'c', 1, 0, 1, clock_timestamp())",
                (manifest_id, key),
            )
            connection.execute(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, size_bytes, "
                "status, archive_manifest_id) VALUES (%s, %s, %s, %s, 'c', 1, %s, %s) "
                "ON CONFLICT (service_id, object_key) DO NOTHING",
                (f"{self.sid}:{key}", self.sid, domain, key, status, owner_manifest),
            )

    def publication(
        self,
        batch_id: str,
        domain: str,
        *,
        status: str,
        age_hours: float = 2,
        rows: int = 5,
        source_keys: tuple[str, ...] = (),
    ) -> None:
        visible_rows = rows if status == "visible" else 0
        source_keys_json = json.dumps(sorted(source_keys)) if source_keys else None
        with self.control.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_publication_manifests (batch_id, service_id, domain, generation, batch_digest, "
                "expected_rows, visible_rows, status, source_keys_json, updated_at) VALUES (%s, %s, %s, '1', "
                "'sha256:x', %s, %s, %s, %s, clock_timestamp() - make_interval(secs => %s))",
                (batch_id, self.sid, domain, rows, visible_rows, status, source_keys_json, age_hours * 3600),
            )

    def status(self, batch_id: str) -> str:
        with self.control.transaction(read_only=True) as connection:
            return connection.execute(
                "SELECT status FROM high_scale_publication_manifests WHERE batch_id=%s", (batch_id,)
            ).fetchone()[0]

    def cleanup(self) -> None:
        with self.control.transaction() as connection:
            connection.execute("DELETE FROM high_scale_publication_manifests WHERE service_id=%s", (self.sid,))
            connection.execute("DELETE FROM high_scale_source_objects WHERE service_id=%s", (self.sid,))
            connection.execute("DELETE FROM high_scale_archive_manifests WHERE service_id=%s", (self.sid,))


@pytest.fixture
def seed(request):
    control = PostgresControlPlane()
    control.create_schema()
    s = _Seed(control, f"svc-reaper-{request.node.name}"[:60])
    s.cleanup()
    yield s
    s.cleanup()


def _superseded_retry(seed: _Seed, orphan: str, replacement: str, domain: str = "request") -> tuple[str, str]:
    """An orphaned attempt whose only source was later acknowledged under ``replacement``."""
    seed.archive(orphan, "request")
    seed.archive(replacement, "request", state="source_deleted", age_hours=1.5)
    seed.source(orphan, f"raw/{orphan}", status="acknowledged", owner_manifest=replacement)
    seed.source(replacement, f"raw/{orphan}", status="acknowledged", owner_manifest=replacement)
    pending = publication_batch_id(orphan, "request", domain)
    seed.publication(pending, domain, status="pending")
    seed.publication(publication_batch_id(replacement, "request", domain), domain, status="visible")
    return pending, publication_batch_id(replacement, "request", domain)


def test_publication_batch_id_follows_coordinator_naming() -> None:
    assert publication_batch_id("m1", "request", "request") == build_batch_id_from_manifest_id("m1")
    assert publication_batch_id("m1", "request", "cmcd") == build_batch_id_from_manifest_id("m1:cmcd")
    assert publication_batch_id("m1", "rum_vitals", "rum_errors") == build_batch_id_from_manifest_id("m1:rum_errors")


def test_publish_refuses_a_superseded_manifest_so_a_late_retry_cannot_double_count() -> None:
    store = InMemoryBatchManifestStore()
    batch = HighScaleBatch("b1", "svc", "request", "1", ({"event_id": "e1"},))
    store.put(BatchManifest("b1", "svc", "request", "1", batch.digest, 1, PublicationStatus.SUPERSEDED))
    client = MagicMock()
    with pytest.raises(SupersededPublication):
        ClickHousePublication(store, client).publish(batch)
    client.insert.assert_not_called()


def test_superseded_status_round_trips(seed) -> None:
    seed.control.create_schema()
    seed.publication("b-sup", "request", status="superseded")
    manifest = seed.control.get_batch_manifest("b-sup")
    assert manifest is not None and manifest.status is PublicationStatus.SUPERSEDED
    publications = {p["domain"]: p for p in seed.control.operational_snapshot(seed.sid)["publications"]}
    assert publications["request"]["pending"] == 0 and publications["request"]["lag_seconds"] == 0


def test_create_schema_builds_the_committed_manifest_index_and_a_second_run_leaves_it(seed) -> None:
    _drop_committed_index(seed.control)
    seed.control.create_schema()
    assert _committed_index(seed.control) == (True, False)
    assert seed.control.ensure_committed_manifest_index() == "present"


def test_an_invalid_leftover_committed_manifest_index_is_dropped_and_rebuilt(seed) -> None:
    _drop_committed_index(seed.control)
    seed.archive("dup-a", "request")
    seed.archive("dup-b", "request")
    with _session() as interrupted, pytest.raises(psycopg.errors.UniqueViolation):
        interrupted.execute(
            f"CREATE UNIQUE INDEX CONCURRENTLY {COMMITTED_MANIFEST_INDEX} "
            "ON high_scale_archive_manifests (service_id) WHERE state = 'manifest_committed'"
        )
    assert _committed_index(seed.control) == (False, True)

    seed.control.create_schema()

    assert _committed_index(seed.control) == (True, False)


def test_committed_manifest_index_build_is_skipped_while_another_pod_holds_the_build_lock(seed) -> None:
    _drop_committed_index(seed.control)
    with _session() as other_pod:
        other_pod.execute("SELECT pg_advisory_lock(%s)", (COMMITTED_MANIFEST_INDEX_LOCK_KEY,))
        assert seed.control.ensure_committed_manifest_index() == "skipped"
        assert _committed_index(seed.control) is None
        other_pod.execute("SELECT pg_advisory_unlock(%s)", (COMMITTED_MANIFEST_INDEX_LOCK_KEY,))
    deadline = time.monotonic() + 10
    while (outcome := seed.control.ensure_committed_manifest_index()) == "skipped" and time.monotonic() < deadline:
        time.sleep(0.05)
    assert outcome == "built"
    assert _committed_index(seed.control) == (True, False)


def test_committed_manifest_index_build_does_not_block_writers(seed) -> None:
    _drop_committed_index(seed.control)
    results: list[str] = []
    errors: list[BaseException] = []
    build_done = threading.Event()

    def _run_build() -> None:
        try:
            results.append(seed.control.ensure_committed_manifest_index())
        except BaseException as exc:  # noqa: BLE001 - surfaced below
            errors.append(exc)
        finally:
            build_done.set()

    with _session(autocommit=False) as open_writer:
        seed.archive("open-writer", "request", connection=open_writer)
        build = threading.Thread(target=_run_build)
        build.start()
        try:
            _wait_for_index_build_to_wait_on_a_lock(build_done)
            with _session() as later_writer:
                later_writer.execute("SET lock_timeout = '2s'")
                seed.archive("later-writer", "request", connection=later_writer)
        finally:
            open_writer.rollback()
            build.join(30)
    assert not build.is_alive()
    assert errors == []
    assert results == ["built"]
    assert _committed_index(seed.control) == (True, False)


def test_a_no_op_schema_bootstrap_takes_no_lock_on_archive_manifests(seed) -> None:
    """A running concurrent index build holds SHARE UPDATE EXCLUSIVE; another pod's boot must not queue behind it."""
    with _session(autocommit=False) as index_build:
        index_build.execute(
            "LOCK TABLE high_scale_archive_manifests, high_scale_source_objects, "
            "high_scale_source_cursors, high_scale_archive_manifest_sources, "
            "high_scale_batch_claims, high_scale_publication_manifests "
            "IN SHARE UPDATE EXCLUSIVE MODE"
        )
        try:
            with seed.control.transaction() as connection:
                connection.execute("SET LOCAL lock_timeout = '1s'")
                connection.execute(SCHEMA_DDL)
        finally:
            index_build.rollback()


def test_schema_bootstrap_waits_for_another_pods_schema_transaction(seed) -> None:
    with _session() as other_pod:
        other_pod.execute("SELECT pg_advisory_lock(%s)", (SCHEMA_LOCK_KEY,))
        try:
            with pytest.raises(psycopg.errors.LockNotAvailable), seed.control.transaction() as connection:
                connection.execute("SET LOCAL lock_timeout = '200ms'")
                connection.execute(SCHEMA_DDL)
        finally:
            other_pod.execute("SELECT pg_advisory_unlock(%s)", (SCHEMA_LOCK_KEY,))


def _create_schema_from_several_pods_at_once(control: PostgresControlPlane, pods: int = 4) -> None:
    barrier = threading.Barrier(pods)
    errors: list[BaseException] = []

    def boot() -> None:
        try:
            barrier.wait(10)
            control.create_schema()
        except BaseException as exc:  # noqa: BLE001 - surfaced by the assertion below
            errors.append(exc)

    threads = [threading.Thread(target=boot) for _ in range(pods)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert [thread for thread in threads if thread.is_alive()] == []
    assert errors == []


def test_several_pods_creating_the_schema_at_once_all_succeed() -> None:
    schema = f"pubreaper_race_{os.getpid()}_{time.monotonic_ns()}"
    with _session() as admin:
        admin.execute(f'CREATE SCHEMA "{schema}"')
    pool = ConnectionPool(
        conninfo=os.environ["METADATA_DSN"],
        kwargs={"autocommit": True, "options": f"-csearch_path={schema}"},
        min_size=4,
        max_size=4,
        timeout=30,
    )
    try:
        pool.open(wait=True)
        control = PostgresControlPlane(pool=pool, pool_timeout=30)
        _create_schema_from_several_pods_at_once(control)
        _create_schema_from_several_pods_at_once(control)

        with pool.connection() as connection:
            checks = connection.execute(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conrelid = 'high_scale_publication_manifests'::regclass AND contype = 'c' "
                "AND pg_get_constraintdef(oid) LIKE '%%status%%'"
            ).fetchall()
            source_checks = connection.execute(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
                "WHERE conrelid = 'high_scale_source_objects'::regclass AND contype = 'c' "
                "AND conname = 'high_scale_source_objects_status_check'"
            ).fetchall()
            index = connection.execute(
                "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(%s)", (COMMITTED_MANIFEST_INDEX,)
            ).fetchone()
        assert len(checks) == 1 and "superseded" in checks[0][0]
        assert len(source_checks) == 1 and "source_missing" in source_checks[0][0]
        assert index is not None and index[0]
    finally:
        pool.close()
        with _session() as admin:
            admin.execute(f'DROP SCHEMA "{schema}" CASCADE')


def test_reaper_supersedes_orphan_only_on_apply_and_is_idempotent(seed) -> None:
    pending, replacement = _superseded_retry(seed, "orphan-1", "replacement-1")
    agg_pending, _ = _superseded_retry(seed, "orphan-2", "replacement-2", domain="request_aggregate")
    reaper = PublicationReaper(control=seed.control, visible_receipts=_no_receipts)

    dry = reaper.reap(seed.sid, apply=False)
    assert set(dry.superseded) == {pending, agg_pending} and dry.applied == 0
    assert seed.status(pending) == "pending" and seed.status(agg_pending) == "pending"

    applied = reaper.reap(seed.sid, apply=True)
    assert applied.applied == 2
    assert seed.status(pending) == "superseded" and seed.status(agg_pending) == "superseded"
    assert seed.status(replacement) == "visible"
    again = reaper.reap(seed.sid, apply=True)
    assert again.superseded == () and again.applied == 0


def test_reaper_keeps_every_row_it_cannot_prove_was_republished(seed) -> None:
    proven, _ = _superseded_retry(seed, "ok", "ok-rep")

    def orphan(name: str, status: str, owner: str | None, *, age_hours: float = 2) -> str:
        seed.archive(name, "request", age_hours=age_hours)
        seed.source(name, f"raw/{name}", status=status, owner_manifest=owner)
        batch_id = publication_batch_id(name, "request", "request")
        seed.publication(batch_id, "request", status="pending", age_hours=age_hours)
        return batch_id

    seed.archive("rep", "request", state="source_deleted")
    seed.publication(publication_batch_id("rep", "request", "request"), "request", status="visible")
    missing = orphan("missing", "source_missing", None)
    retrying = orphan("retrying", "discovered", None)
    own = orphan("own", "acknowledged", "own")
    young = orphan("young", "acknowledged", "rep", age_hours=0.1)
    seed.archive("rep-pending", "request", state="source_deleted")
    seed.publication(publication_batch_id("rep-pending", "request", "request"), "request", status="pending")
    rep_pending = orphan("rep-not-visible", "acknowledged", "rep-pending")
    seed.archive("rep-absent", "request", state="source_deleted")
    rep_absent = orphan("rep-without-publication", "acknowledged", "rep-absent")
    receipt = orphan("receipt-visible", "acknowledged", "rep")
    receipt_uuid = publication_batch_uuid(seed.sid, "request", "1", receipt)

    reaper = PublicationReaper(control=seed.control, visible_receipts=lambda _s, uuids: {receipt_uuid} & set(uuids))
    result = reaper.reap(seed.sid, apply=True)

    assert result.superseded == (proven,)
    assert result.reconciled == (receipt,)
    assert seed.status(receipt) == "visible"
    for kept in (missing, retrying, own, young, rep_pending, rep_absent):
        assert seed.status(kept) == "pending", kept
    assert result.kept == {
        "sources_not_republished": 3,
        "clickhouse_rows_unverified": 1,
        "replacement_not_visible": 2,
    }


def test_reaper_supersedes_rum_sibling_when_some_replacements_had_no_rows_for_that_domain(seed) -> None:
    seed.archive("rum-orphan", "rum_vitals")
    seed.archive("rum-rep-a", "rum_vitals", state="source_deleted")
    seed.archive("rum-rep-b", "rum_vitals", state="source_deleted")
    seed.source("rum-orphan", "raw/rum/a", status="acknowledged", owner_manifest="rum-rep-a", domain="rum_vitals")
    seed.source("rum-orphan", "raw/rum/b", status="source_deleted", owner_manifest="rum-rep-b", domain="rum_vitals")
    sibling = publication_batch_id("rum-orphan", "rum_vitals", "rum_errors")
    seed.publication(sibling, "rum_errors", status="pending")
    seed.publication(publication_batch_id("rum-rep-a", "rum_vitals", "rum_errors"), "rum_errors", status="visible")

    result = PublicationReaper(control=seed.control, visible_receipts=_no_receipts).reap(seed.sid, apply=True)

    assert result.superseded == (sibling,) and seed.status(sibling) == "superseded"


def test_reaper_max_age_window_and_pages_cover_every_orphan(seed) -> None:
    recent = [_superseded_retry(seed, f"recent-{i}", f"recent-rep-{i}")[0] for i in range(3)]
    old, _ = _superseded_retry(seed, "old", "old-rep")
    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_archive_manifests SET created_at = clock_timestamp() - interval '3 days' "
            "WHERE manifest_id = 'old'"
        )
    reaper = PublicationReaper(control=seed.control, visible_receipts=_no_receipts)

    first = reaper.reap(seed.sid, apply=False, max_age_seconds=86400, limit=2)
    second = reaper.reap(seed.sid, apply=False, max_age_seconds=86400, limit=2, after=first.cursor)
    assert first.cursor is not None and second.cursor is None
    assert set(first.superseded) | set(second.superseded) == set(recent)

    backlog = reaper.reap(seed.sid, apply=False)
    assert set(backlog.superseded) == {*recent, old}


def test_mark_superseded_never_overwrites_a_publication_that_became_visible(seed) -> None:
    seed.publication("raced", "request", status="visible")
    seed.publication("stuck", "request", status="pending")
    assert seed.control.mark_publications_superseded(seed.sid, ("raced", "stuck")) == 1
    assert seed.status("raced") == "visible" and seed.status("stuck") == "superseded"


def _unprovable_orphans(seed: _Seed) -> dict[str, str]:
    """Pending publications the reaper cannot prove, keyed by why, plus a proven one and a recent one."""

    def orphan(name: str, status: str, owner: str | None, *, age_hours: float) -> str:
        seed.archive(name, "request", age_hours=age_hours)
        seed.source(name, f"raw/{name}", status=status, owner_manifest=owner)
        batch_id = publication_batch_id(name, "request", "request")
        seed.publication(batch_id, "request", status="pending", age_hours=age_hours)
        return batch_id

    seed.archive("rep-pending", "request", state="source_deleted")
    seed.publication(
        publication_batch_id("rep-pending", "request", "request"), "request", status="pending", age_hours=0.5
    )
    return {
        "lost": orphan("lost", "source_missing", None, age_hours=24 * 10),
        "not_visible": orphan("not-visible", "acknowledged", "rep-pending", age_hours=24 * 10),
        "recent_loss": orphan("recent-loss", "source_missing", None, age_hours=24 * 2),
        "receipt": orphan("receipt", "source_missing", None, age_hours=24 * 10),
        "proven": _superseded_retry(seed, "proven", "proven-rep")[0],
    }


def test_reaper_abandons_only_old_unprovable_publications_and_only_on_apply(seed) -> None:
    rows = _unprovable_orphans(seed)
    receipt_uuid = publication_batch_uuid(seed.sid, "request", "1", rows["receipt"])
    reaper = PublicationReaper(control=seed.control, visible_receipts=lambda _s, uuids: {receipt_uuid} & set(uuids))

    dry = reaper.reap(seed.sid, apply=False, abandon_after_seconds=7 * 86400)
    assert set(dry.abandoned) == {rows["lost"], rows["not_visible"]} and dry.applied == 0
    assert all(seed.status(b) == "pending" for b in dry.abandoned)

    applied = reaper.reap(seed.sid, apply=True, abandon_after_seconds=7 * 86400)
    assert applied.abandoned_applied == 2
    assert seed.status(rows["lost"]) == "abandoned" and seed.status(rows["not_visible"]) == "abandoned"
    assert seed.status(rows["recent_loss"]) == "pending" and seed.status(rows["receipt"]) == "visible"
    assert seed.status(rows["proven"]) == "superseded"


def test_reaper_never_abandons_without_an_explicit_age(seed) -> None:
    rows = _unprovable_orphans(seed)
    result = PublicationReaper(control=seed.control, visible_receipts=_no_receipts).reap(seed.sid, apply=True)
    assert result.abandoned == () and seed.status(rows["lost"]) == "pending"


def test_publish_refuses_an_abandoned_manifest() -> None:
    store = InMemoryBatchManifestStore()
    batch = HighScaleBatch("b1", "svc", "request", "1", ({"event_id": "e1"},))
    store.put(BatchManifest("b1", "svc", "request", "1", batch.digest, 1, PublicationStatus.ABANDONED))
    client = MagicMock()
    with pytest.raises(SupersededPublication):
        ClickHousePublication(store, client).publish(batch)
    client.insert.assert_not_called()


def test_abandoned_status_round_trips_and_never_overwrites_a_visible_publication(seed) -> None:
    seed.publication("b-gone", "request", status="pending")
    seed.publication("b-raced", "request", status="visible")
    assert seed.control.mark_publications_abandoned(seed.sid, ("b-gone", "b-raced")) == 1
    manifest = seed.control.get_batch_manifest("b-gone")
    assert manifest is not None and manifest.status is PublicationStatus.ABANDONED
    assert seed.status("b-raced") == "visible"
    publications = {p["domain"]: p for p in seed.control.operational_snapshot(seed.sid)["publications"]}
    assert publications["request"]["pending"] == 0


def test_cli_abandons_old_unprovable_publications_only_with_apply(seed, monkeypatch, capsys) -> None:
    rows = _unprovable_orphans(seed)
    monkeypatch.setattr(publication_reaper, "_visible_receipts_from_environment", lambda: _no_receipts)
    args = ["--service-id", seed.sid, "--abandon-older-than-days", "7"]

    assert publication_reaper.main(args) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["would_abandon"] == {"request": 3} and report["abandoned"] == 0
    assert seed.status(rows["lost"]) == "pending"

    assert publication_reaper.main([*args, "--apply"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["abandoned"] == 3 and report["applied"] == 1
    assert {seed.status(rows[k]) for k in ("lost", "not_visible", "receipt")} == {"abandoned"}
    assert seed.status(rows["recent_loss"]) == "pending"

    with pytest.raises(SystemExit):
        publication_reaper.main(["--service-id", seed.sid, "--abandon-older-than-days", "0"])


def test_automatic_reaping_is_throttled_and_covers_older_orphans() -> None:
    clock = iter([1000.0, 1100.0, 1700.0])
    reaper = PublicationReaper(control=MagicMock(), visible_receipts=_no_receipts, clock=lambda: next(clock))
    reaper.reap = MagicMock(return_value=publication_reaper.ReapResult((), {}, 0, 0, None))  # type: ignore[method-assign]
    for _ in range(3):
        reaper.maybe_reap("svc")
    assert reaper.reap.call_count == 2
    kwargs = reaper.reap.call_args.kwargs
    assert kwargs["apply"] is True and kwargs["max_age_seconds"] is None
    assert kwargs.get("abandon_after_seconds") is None


def test_deletion_sweeper_runs_the_publication_reaper_and_survives_its_failure() -> None:
    control = MagicMock()
    control.deletable_sources.return_value = ()
    reaper = MagicMock()
    reaper.maybe_reap.side_effect = RuntimeError("pg down")
    sweeper = HighScaleDeletionSweeper(control=control, controller=MagicMock(), publication_reaper=reaper)
    sweeper.sweep(service_id="svc")
    reaper.maybe_reap.assert_called_once_with("svc")


@pytest.mark.no_postgres
def test_deletion_sweeper_gates_reaper_slot_when_sweep_interval_disabled() -> None:
    calls: list[tuple[str, str, float]] = []

    class _SlotControl:
        def __init__(self) -> None:
            self.slots = iter([False, True])

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, min_interval_seconds: float) -> bool:
            calls.append((service_id, domain, min_interval_seconds))
            return next(self.slots)

        def deletable_sources(self, service_id: str, *, limit: int):
            return ()

    reaper = MagicMock(spec=PublicationReaper)
    reaper._interval_seconds = 90.0
    sweeper = HighScaleDeletionSweeper(
        control=_SlotControl(),
        controller=MagicMock(),
        publication_reaper=reaper,
        min_sweep_interval_seconds=0.0,
    )

    sweeper.sweep(service_id="svc")
    reaper.drain_bounded.assert_not_called()
    sweeper.sweep(service_id="svc")
    reaper.drain_bounded.assert_called_once_with("svc")
    assert calls == [
        ("svc", "__publication_reaper__", 90.0),
        ("svc", "__publication_reaper__", 90.0),
    ]


def test_clickhouse_visible_receipts_inlines_only_validated_uuids() -> None:
    client = MagicMock()
    good = "b63eba3a-45ec-1679-9355-76ae6be2d4ee"
    client.execute.return_value = [{"batch_id": good}]
    check = clickhouse_visible_receipts(client)
    assert check("svc", frozenset({good})) == {good}
    sql, params = client.execute.call_args.args
    assert (
        f"'{good}'" in sql
        and "PREWHERE service_id={service_id:String} AND batch_id IN (" in sql
        and "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) = 'visible'" in sql
        and "FINAL" not in sql
        and params == {"service_id": "svc"}
    )
    with pytest.raises(ValueError):
        check("svc", frozenset({"x') OR 1=1 --"}))
    client.execute.reset_mock()
    assert check("svc", frozenset()) == set()
    client.execute.assert_not_called()


@pytest.mark.no_postgres
def test_clickhouse_visible_receipts_chunks_large_uuid_sets() -> None:
    from uuid import UUID

    calls: list[tuple[str, dict | None]] = []
    batch_uuids = frozenset(str(UUID(int=i + 1)) for i in range(2500))
    sorted_uuids = sorted(batch_uuids)

    class _ChunkClient:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            calls.append((sql, params))
            chunk = [bid for bid in sorted_uuids if f"'{bid}'" in sql]
            if "visible_rows" in sql:
                return [{"batch_id": bid, "visible_rows": 7} for bid in chunk]
            return [{"batch_id": bid} for bid in chunk]

    check = clickhouse_visible_receipts(_ChunkClient())
    res = check("svc", batch_uuids)
    assert len(res) == 2500
    assert len(calls) == 3
    assert all(len(sql.encode("utf-8")) < 65536 for sql, _ in calls)

    calls.clear()
    rows_res = check.with_rows("svc", batch_uuids)  # type: ignore[attr-defined]
    assert len(rows_res) == 2500 and all(v == 7 for v in rows_res.values())
    assert len(calls) == 3
    assert all(len(sql.encode("utf-8")) < 65536 for sql, _ in calls)


def test_cli_is_a_dry_run_unless_apply_is_given(seed, monkeypatch, capsys) -> None:
    pending, _ = _superseded_retry(seed, "cli-orphan", "cli-rep")
    monkeypatch.setattr(publication_reaper, "_visible_receipts_from_environment", lambda: _no_receipts)

    assert publication_reaper.main(["--service-id", seed.sid]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["apply"] is False and report["would_supersede"] == {"request": 1} and report["applied"] == 0
    assert seed.status(pending) == "pending"

    assert publication_reaper.main(["--service-id", seed.sid, "--apply"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["applied"] == 1 and seed.status(pending) == "superseded"


@pytest.mark.parametrize("reap_fails", [False, True])
def test_cli_closes_the_metadata_pool_it_opened_so_the_process_exits_promptly(monkeypatch, capsys, reap_fails) -> None:
    opened = install_fake_pg_pool(monkeypatch)
    monkeypatch.setattr(publication_reaper, "_visible_receipts_from_environment", lambda: _no_receipts)

    def reap(self, service_id, **_kwargs):
        if reap_fails:
            raise RuntimeError("pg down")
        return publication_reaper.ReapResult((), {}, 0, 0, None)

    monkeypatch.setattr(PublicationReaper, "reap", reap)

    if reap_fails:
        with pytest.raises(RuntimeError, match="pg down"):
            publication_reaper.main(["--service-id", "svc"])
    else:
        assert publication_reaper.main(["--service-id", "svc"]) == 0
    assert len(opened) == 1 and opened[0].closed
    assert pg_pool._pool is None


def test_cli_leaves_an_already_open_metadata_pool_open(monkeypatch, capsys) -> None:
    install_fake_pg_pool(monkeypatch)
    shared = pg_pool.get_pg_pool()
    monkeypatch.setattr(publication_reaper, "_visible_receipts_from_environment", lambda: _no_receipts)
    monkeypatch.setattr(
        PublicationReaper, "reap", lambda self, service_id, **_: publication_reaper.ReapResult((), {}, 0, 0, None)
    )

    assert publication_reaper.main(["--service-id", "svc"]) == 0
    assert pg_pool._pool is shared and not shared.closed


def test_reaper_reconciles_pending_manifest_already_visible_in_clickhouse_with_visible_rows(seed) -> None:
    seed.archive("vis-m", "request", state="source_deleted", age_hours=30)
    batch_id = publication_batch_id("vis-m", "request", "request")
    seed.publication(batch_id, "request", status="pending", age_hours=30, rows=42)
    batch_uuid = publication_batch_uuid(seed.sid, "request", "1", batch_id)

    ch_client = MagicMock()
    ch_client.execute.side_effect = [
        [{"batch_id": batch_uuid}],
        [{"batch_id": batch_uuid, "visible_rows": 37}],
    ]
    reaper = PublicationReaper(control=seed.control, visible_receipts=clickhouse_visible_receipts(ch_client))

    dry = reaper.reap(seed.sid, apply=False)
    assert dry.reconciled == (batch_id,)
    assert dry.reconciled_applied == 0
    assert seed.status(batch_id) == "pending"

    ch_client.execute.side_effect = [
        [{"batch_id": batch_uuid}],
        [{"batch_id": batch_uuid, "visible_rows": 37}],
    ]
    applied = reaper.reap(seed.sid, apply=True)
    assert applied.reconciled == (batch_id,)
    assert applied.reconciled_applied == 1
    assert seed.status(batch_id) == "visible"
    manifest = seed.control.get_batch_manifest(batch_id)
    assert manifest is not None and manifest.visible_rows == 37


def test_pending_publication_manifests_and_maybe_reap_clear_old_and_moved_orphans(seed) -> None:
    old_sup, rep = _superseded_retry(seed, "old-moved", "old-moved-rep")
    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_archive_manifests SET state='source_deleted', "
            "created_at = clock_timestamp() - interval '3 days' WHERE manifest_id='old-moved'"
        )
        connection.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '3 days' "
            "WHERE batch_id=%s",
            (old_sup,),
        )

    seed.archive("old-vis", "request", state="source_deleted", age_hours=72)
    old_vis = publication_batch_id("old-vis", "request", "request")
    seed.publication(old_vis, "request", status="pending", age_hours=72, rows=15)
    old_vis_uuid = publication_batch_uuid(seed.sid, "request", "1", old_vis)

    pending_rows = seed.control.pending_publication_manifests(seed.sid, min_age_seconds=3600)
    assert {r["batch_id"] for r in pending_rows} == {old_sup, old_vis}

    reaper = PublicationReaper(control=seed.control, visible_receipts=lambda _s, uuids: {old_vis_uuid} & set(uuids))
    result = reaper.maybe_reap(seed.sid)
    assert result is not None
    assert seed.status(old_sup) == "superseded"
    assert seed.status(old_vis) == "visible"
    assert seed.status(rep) == "visible"


def test_reaper_from_environment_defaults_and_stale_request_batch_reaping(
    seed, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("HIGH_SCALE_PUBLICATION_REAPER_ENABLED", raising=False)
    monkeypatch.delenv("HIGH_SCALE_PUBLICATION_REAPER_GRACE_SECONDS", raising=False)
    monkeypatch.delenv("HIGH_SCALE_PUBLICATION_REAPER_INTERVAL_SECONDS", raising=False)
    monkeypatch.delenv("HIGH_SCALE_PUBLICATION_REAPER_MAX_AGE_SECONDS", raising=False)

    direct = PublicationReaper(control=seed.control, visible_receipts=_no_receipts)
    assert direct.grace_seconds == 3600.0
    assert direct._interval_seconds == 600.0

    ch = MagicMock()
    ch.execute.return_value = []
    env_reaper = publication_reaper.reaper_from_environment(seed.control, ch)
    assert env_reaper is not None
    assert env_reaper.grace_seconds == 300.0
    assert env_reaper._interval_seconds == 60.0

    # A 6-minute-old pending request orphan whose source was republished under a visible replacement is superseded.
    seed.archive("req-orphan-6m", "request", age_hours=0.1)
    seed.archive("req-rep-visible", "request", state="manifest_committed", age_hours=0.05)
    seed.source("req-orphan-6m", "raw/req-6m", status="acknowledged", owner_manifest="req-rep-visible")
    seed.source("req-rep-visible", "raw/req-6m", status="acknowledged", owner_manifest="req-rep-visible")
    orphan_batch = publication_batch_id("req-orphan-6m", "request", "request")
    rep_batch = publication_batch_id("req-rep-visible", "request", "request")
    seed.publication(orphan_batch, "request", status="pending", age_hours=0.1)
    seed.publication(rep_batch, "request", status="visible", age_hours=0.05)

    reap_res = env_reaper.maybe_reap(seed.sid)
    assert reap_res is not None
    assert orphan_batch in reap_res.superseded
    assert seed.status(orphan_batch) == "superseded"
    assert seed.status(rep_batch) == "visible"


def _seed_source_object(
    seed: _Seed,
    key: str,
    *,
    domain: str = "request",
    status: str = "appended",
    age_seconds: float = 900.0,
) -> None:
    with seed.control.transaction() as connection:
        connection.execute(
            "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, size_bytes, "
            "status, discovered_at) VALUES (%s, %s, %s, %s, 'c', 1, %s, "
            "clock_timestamp() - make_interval(secs => %s)) "
            "ON CONFLICT (service_id, object_key) DO UPDATE SET status=EXCLUDED.status",
            (f"{seed.sid}:{key}", seed.sid, domain, key, status, age_seconds),
        )


def test_reaper_retires_direct_ingest_pending_manifest_with_source_keys_when_durable_and_zero_ch_rows(seed) -> None:
    _seed_source_object(seed, "raw/request/active-1.gz", status="discovered")
    b_active = build_batch_id_from_manifest_id("ingest-active")
    seed.control.put_batch_manifest(
        BatchManifest(
            b_active,
            seed.sid,
            "request",
            "1",
            "sha256:a",
            10,
            PublicationStatus.PENDING,
            source_keys=("raw/request/active-1.gz",),
        )
    )

    _seed_source_object(seed, "raw/request/ch-rows.gz", status="appended")
    b_ch_rows = build_batch_id_from_manifest_id("ingest-ch-rows")
    ch_uuid_rows = publication_batch_uuid(seed.sid, "request", "1", b_ch_rows)
    seed.control.put_batch_manifest(
        BatchManifest(
            b_ch_rows,
            seed.sid,
            "request",
            "1",
            "sha256:b",
            10,
            PublicationStatus.PENDING,
            source_keys=("raw/request/ch-rows.gz",),
        )
    )

    _seed_source_object(seed, "raw/request/done-1.gz", status="appended")
    _seed_source_object(seed, "raw/request/done-2.gz", status="acknowledged")
    b_done = build_batch_id_from_manifest_id("ingest-done:security_dimensions")
    seed.control.put_batch_manifest(
        BatchManifest(
            b_done,
            seed.sid,
            "security_dimensions",
            "1",
            "sha256:c",
            5,
            PublicationStatus.PENDING,
            source_keys=("raw/request/done-2.gz", "raw/request/done-1.gz"),
        )
    )

    _seed_source_object(seed, "raw/rum/done-rum.gz", domain="rum_vitals", status="appended")
    b_rum = build_batch_id_from_manifest_id("ingest-rum:rum_errors")
    seed.control.put_batch_manifest(
        BatchManifest(
            b_rum,
            seed.sid,
            "rum_errors",
            "1",
            "sha256:d",
            3,
            PublicationStatus.PENDING,
            source_keys=("raw/rum/done-rum.gz",),
        )
    )

    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '10 minutes' "
            "WHERE service_id=%s",
            (seed.sid,),
        )

    no_checker_res = PublicationReaper(control=seed.control, visible_receipts=_no_receipts).reap(
        seed.sid, apply=True, grace_seconds=300.0
    )
    assert no_checker_res.superseded == ()
    assert seed.status(b_done) == "pending"

    def raising_checker(_sid: str, _dom: str, _uid: str) -> bool:
        raise RuntimeError("ch down")

    err_res = PublicationReaper(
        control=seed.control, visible_receipts=_no_receipts, zero_rows_checker=raising_checker
    ).reap(seed.sid, apply=True, grace_seconds=300.0)
    assert err_res.superseded == ()
    assert seed.status(b_done) == "pending"

    checked_calls: list[tuple[str, str, str]] = []

    def checker(sid: str, dom: str, batch_uuid: str) -> bool:
        checked_calls.append((sid, dom, batch_uuid))
        return batch_uuid != ch_uuid_rows

    res = PublicationReaper(control=seed.control, visible_receipts=_no_receipts, zero_rows_checker=checker).reap(
        seed.sid, apply=True, grace_seconds=300.0
    )
    assert set(res.superseded) == {b_done, b_rum}
    assert seed.status(b_done) == "superseded"
    assert seed.status(b_rum) == "superseded"
    assert seed.status(b_active) == "pending"
    assert seed.status(b_ch_rows) == "pending"
    assert any(dom == "security_dimensions" for _, dom, _ in checked_calls)
    assert any(dom == "rum_errors" for _, dom, _ in checked_calls)


def test_reaper_retires_legacy_direct_ingest_pending_manifest_without_source_keys_after_600s(seed) -> None:
    _seed_source_object(seed, "raw/request/legacy-durable.gz", status="appended", age_seconds=1200.0)
    b_legacy = build_batch_id_from_manifest_id("ingest-legacy-1")
    seed.publication(b_legacy, "request", status="pending", age_hours=0.12)  # ~432s (< 600s)

    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: True,
    )

    young_res = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert young_res.superseded == ()
    assert young_res.kept.get("recently_updated", 0) == 1
    assert seed.status(b_legacy) == "pending"

    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '12 minutes' "
            "WHERE batch_id=%s",
            (b_legacy,),
        )
    _seed_source_object(seed, "raw/request/legacy-uncommitted.gz", status="claimed", age_seconds=1000.0)
    blocked_res = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert blocked_res.superseded == ()
    assert seed.status(b_legacy) == "pending"

    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_source_objects SET status='acknowledged' WHERE service_id=%s AND object_key=%s",
            (seed.sid, "raw/request/legacy-uncommitted.gz"),
        )
    _seed_source_object(seed, "raw/request/expired-missing.gz", status="source_missing", age_seconds=1200.0)
    _seed_source_object(seed, "raw/request/newer-discovered.gz", status="discovered", age_seconds=60.0)

    ok_res = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert ok_res.superseded == (b_legacy,)
    assert seed.status(b_legacy) == "superseded"


@pytest.mark.no_postgres
def test_has_settled_durable_sources_before_excludes_terminal_source_missing() -> None:
    import re
    from contextlib import contextmanager
    from datetime import UTC, datetime

    executed: list[tuple[str, tuple[object, ...] | None]] = []

    class _FakeResult:
        def fetchone(self) -> tuple[bool, bool]:
            return (True, False)

    class _FakeConn:
        def execute(self, sql: str, params: tuple[object, ...] | None = None) -> _FakeResult:
            executed.append((sql, params))
            return _FakeResult()

    control = object.__new__(PostgresControlPlane)

    @contextmanager
    def _fake_tx(*, read_only: bool = False):  # noqa: ARG001
        yield _FakeConn()

    control.transaction = _fake_tx  # type: ignore[method-assign]
    cutoff = datetime(2026, 11, 22, 23, 19, tzinfo=UTC)
    assert control.has_settled_durable_sources_before("svc-reaper", "request", cutoff=cutoff) is True
    assert [sql for sql, _ in executed[:2]] == [
        "SET LOCAL enable_sort = off",
        "SET LOCAL enable_incremental_sort = off",
    ]
    assert len(executed) == 3
    sql = executed[2][0]
    assert "source_missing" not in sql
    all_statuses = (
        "acknowledged",
        "appended",
        "archived",
        "claimed",
        "discovered",
        "source_deleted",
        "source_missing",
    )
    durable_sql, unfinished_sql = sql.split("), EXISTS (")
    durable_ranges = re.findall(r"status BETWEEN '(\w+)' AND '(\w+)'", durable_sql)
    unfinished_ranges = re.findall(r"status BETWEEN '(\w+)' AND '(\w+)'", unfinished_sql)
    durable_matched = {s for s in all_statuses if any(lo <= s <= hi for lo, hi in durable_ranges)}
    unfinished_matched = {s for s in all_statuses if any(lo <= s <= hi for lo, hi in unfinished_ranges)}
    if "status='discovered'" in unfinished_sql:
        unfinished_matched.add("discovered")
    assert durable_matched == {"acknowledged", "appended", "source_deleted"}
    assert unfinished_matched == {"archived", "claimed", "discovered"}
    assert "source_missing" not in durable_matched | unfinished_matched
    for probe in (durable_sql + "\n" + unfinished_sql).split("UNION ALL"):
        assert "ORDER BY " in probe and "LIMIT 1" in probe


def test_reaper_from_environment_wires_clickhouse_zero_rows_checker(seed) -> None:
    _seed_source_object(seed, "raw/request/env-1.gz", status="appended", age_seconds=900.0)
    b_env = build_batch_id_from_manifest_id("ingest-env-1")
    seed.control.put_batch_manifest(
        BatchManifest(
            b_env,
            seed.sid,
            "request",
            "1",
            "sha256:e",
            1,
            PublicationStatus.PENDING,
            source_keys=("raw/request/env-1.gz",),
        )
    )
    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '10 minutes' "
            "WHERE batch_id=%s",
            (b_env,),
        )

    ch = MagicMock()

    def _exec(sql: str, *_a: object, **_kw: object) -> list[dict]:
        if "SELECT count() AS row_count FROM `request_facts`" in sql:
            return [{"row_count": 0}]
        return []

    ch.execute.side_effect = _exec
    env_reaper = publication_reaper.reaper_from_environment(seed.control, ch)
    assert env_reaper is not None
    res = env_reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert res.superseded == (b_env,)
    assert seed.status(b_env) == "superseded"
    assert any(
        "SELECT toString(batch_id) AS batch_id_str FROM (SELECT DISTINCT batch_id FROM `request_facts`" in call.args[0]
        for call in ch.execute.call_args_list
    )
    assert env_reaper._zero_rows_checker is not None
    assert env_reaper._zero_rows_checker(seed.sid, "request", publication_batch_uuid(seed.sid, "request", "1", b_env))
    assert any("SELECT count() AS row_count FROM `request_facts`" in call.args[0] for call in ch.execute.call_args_list)


def test_coordinator_threads_source_keys_into_the_publication_manifest(seed) -> None:
    from backend.high_scale.archive import (
        ArchivePublication,
        InMemoryObjectStore,
        InsertReceipt,
        PostgresBatchManifestStore,
    )
    from backend.high_scale.ingest_controller import HighScaleIngestController, SourceObjectDescriptor

    seed.control.initialize_owner(seed.sid, owner="high_scale", source_cursor="cur-0")
    payload = b'{"timestamp":"2026-11-20T12:00:00Z","url":"/p","status":200}\n'
    key = "raw/request/threaded-1.gz"
    seed.control.discover_source(
        seed.sid,
        "request",
        key,
        "sha256:t1",
        size_bytes=len(payload),
        version="v1",
        expected_owner="high_scale",
        expected_owner_epoch=1,
    )
    seed.control.claim_source(seed.sid, key, "worker-1", expected_owner="high_scale", expected_owner_epoch=1)

    class _FailingChAdapter:
        def insert(self, batch: HighScaleBatch) -> InsertReceipt:
            raise RuntimeError("transient ch outage")

        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            pass

    controller = HighScaleIngestController(
        ownership=seed.control,  # type: ignore[arg-type]
        ledger=seed.control,  # type: ignore[arg-type]
        control_plane=seed.control,
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=ClickHousePublication(PostgresBatchManifestStore(seed.control), _FailingChAdapter()),  # type: ignore[arg-type]
        worker_id="worker-1",
        defer_archive_flush=True,
    )
    desc = SourceObjectDescriptor(key, "sha256:t1", len(payload), "v1")
    with pytest.raises(RuntimeError, match="transient ch outage"):
        controller.ingest_batch(service_id=seed.sid, domain="request", sources_payloads=[(desc, payload)])

    with seed.control.transaction() as connection:
        connection.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '10 minutes' "
            "WHERE service_id=%s",
            (seed.sid,),
        )
    pending = seed.control.pending_publication_manifests(seed.sid, min_age_seconds=300.0)
    assert len(pending) == 1
    assert pending[0]["source_keys"] == (key,)
    manifest = seed.control.get_batch_manifest(pending[0]["batch_id"])
    assert manifest is not None and manifest.source_keys == (key,)


def test_pending_publication_manifests_keyset_pagination_and_unblocked_reap_pages(seed, monkeypatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_PUBLICATION_REAPER_LIMIT", raising=False)
    env_reaper = publication_reaper.reaper_from_environment(seed.control, MagicMock())
    assert env_reaper is not None and env_reaper._limit == 1000
    monkeypatch.setenv("HIGH_SCALE_PUBLICATION_REAPER_LIMIT", "450")
    custom_reaper = publication_reaper.reaper_from_environment(seed.control, MagicMock())
    assert custom_reaper is not None and custom_reaper._limit == 450

    # Create 3 stuck archive orphans so committed_archive_manifests cursor is non-None at limit=2.
    for i in range(3):
        mid = f"stuck-arch-{i}"
        seed.archive(mid, "request", age_hours=5 - i * 0.1)
        seed.source(mid, f"raw/stuck-arch-{i}.gz", status="discovered", owner_manifest=None)
        seed.publication(
            publication_batch_id(mid, "request", "request"), "request", status="pending", age_hours=5 - i * 0.1
        )

    # Create 2 older stuck direct pending rows and 2 newer provable direct pending rows.
    stuck_direct: list[str] = []
    for i in range(2):
        key = f"raw/request/head-stuck-{i}.gz"
        _seed_source_object(seed, key, status="discovered", age_seconds=1800)
        bid = build_batch_id_from_manifest_id(f"head-stuck-{i}")
        stuck_direct.append(bid)
        seed.control.put_batch_manifest(
            BatchManifest(
                bid, seed.sid, "request", "1", f"sha256:hs{i}", 2, PublicationStatus.PENDING, source_keys=(key,)
            )
        )
        with seed.control.transaction() as conn:
            conn.execute(
                "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - make_interval(secs => %s) "
                "WHERE batch_id = %s",
                (4000 - i * 100, bid),
            )

    provable_direct: list[str] = []
    for i in range(2):
        key = f"raw/request/tail-ok-{i}.gz"
        _seed_source_object(seed, key, status="appended", age_seconds=1800)
        bid = build_batch_id_from_manifest_id(f"tail-ok-{i}")
        provable_direct.append(bid)
        seed.control.put_batch_manifest(
            BatchManifest(
                bid, seed.sid, "request", "1", f"sha256:to{i}", 2, PublicationStatus.PENDING, source_keys=(key,)
            )
        )
        with seed.control.transaction() as conn:
            conn.execute(
                "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - make_interval(secs => %s) "
                "WHERE batch_id = %s",
                (2000 - i * 100, bid),
            )

    p1 = seed.control.pending_publication_manifests(seed.sid, min_age_seconds=300.0, limit=2)
    assert len(p1) == 2
    p2 = seed.control.pending_publication_manifests(
        seed.sid, min_age_seconds=300.0, after=(p1[-1]["updated_at"], p1[-1]["batch_id"]), limit=2
    )
    assert len(p2) == 2
    assert {r["batch_id"] for r in p1}.isdisjoint({r["batch_id"] for r in p2})

    now = [1000.0]
    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: True,
        grace_seconds=300.0,
        interval_seconds=60.0,
        limit=2,
        clock=lambda: now[0],
    )
    res1 = reaper.maybe_reap(seed.sid)
    assert res1 is not None
    assert res1.cursor is not None
    assert res1.pending_cursor is not None
    assert res1.superseded == ()

    # Backlog catchup allows next pass after min(5.0, interval_seconds) = 5.0s, not 60.0s.
    now[0] = 1004.0
    assert reaper.maybe_reap(seed.sid) is None
    now[0] = 1005.0
    res2 = reaper.maybe_reap(seed.sid)
    assert res2 is not None
    # Keep stepping until both cursors drain; tail provable direct rows must be superseded.
    superseded_all = set(res2.superseded)
    for _ in range(5):
        now[0] += 5.0
        nxt = reaper.maybe_reap(seed.sid)
        if nxt is not None:
            superseded_all.update(nxt.superseded)
    assert set(provable_direct) <= superseded_all
    assert all(seed.status(bid) == "superseded" for bid in provable_direct)
    assert all(seed.status(bid) == "pending" for bid in stuck_direct)

    # Once zero-progress sweeps persist (or cursors drain with no changes), normal interval_seconds (60s) resumes.
    if reaper._next_interval[seed.sid] != 60.0:
        for _ in range(5):
            now[0] += 5.0
            candidate = reaper.maybe_reap(seed.sid)
            if candidate is not None and candidate.applied == 0 and reaper._next_interval[seed.sid] == 60.0:
                break
    assert reaper._next_interval[seed.sid] == 60.0
    now[0] += 30.0
    assert reaper.maybe_reap(seed.sid) is None
    now[0] += 31.0
    assert reaper.maybe_reap(seed.sid) is not None


def test_reaper_supersedes_direct_pending_row_with_source_keys_even_when_archive_manifest_exists(seed) -> None:
    seed.archive("direct-with-arch", "request", state="manifest_committed", age_hours=2)
    key = "raw/request/direct-reingested.gz"
    _seed_source_object(seed, key, status="appended", age_seconds=900.0)
    batch_id = publication_batch_id("direct-with-arch", "request", "request")
    seed.control.put_batch_manifest(
        BatchManifest(
            batch_id,
            seed.sid,
            "request",
            "1",
            "sha256:da",
            4,
            PublicationStatus.PENDING,
            source_keys=(key,),
        )
    )
    with seed.control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '15 minutes' "
            "WHERE batch_id = %s",
            (batch_id,),
        )

    res = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: True,
    ).reap(seed.sid, apply=True, grace_seconds=300.0)
    assert batch_id in res.superseded
    assert seed.status(batch_id) == "superseded"


def test_source_statuses_for_keys_and_auto_abandon_for_source_missing(seed) -> None:
    _seed_source_object(seed, "raw/rum/v-ok.gz", domain="rum_vitals", status="appended", age_seconds=900.0)
    _seed_source_object(seed, "raw/rum/e-miss.gz", domain="rum_errors", status="source_missing", age_seconds=900.0)
    statuses = seed.control.source_statuses_for_keys(
        seed.sid, ("rum_vitals", "rum_errors"), ("raw/rum/v-ok.gz", "raw/rum/e-miss.gz", "raw/rum/untracked.gz")
    )
    assert statuses == {"raw/rum/v-ok.gz": "appended", "raw/rum/e-miss.gz": "source_missing"}

    # 1. Direct pending row with rum_vitals + rum_errors keys where one is source_missing.
    b_direct_missing = build_batch_id_from_manifest_id("direct-rum-miss")
    seed.control.put_batch_manifest(
        BatchManifest(
            b_direct_missing,
            seed.sid,
            "rum_vitals",
            "1",
            "sha256:rm",
            5,
            PublicationStatus.PENDING,
            source_keys=("raw/rum/v-ok.gz", "raw/rum/e-miss.gz"),
        )
    )
    # 2. Direct pending row with source_missing but ClickHouse still has rows -> kept as clickhouse_rows_present.
    _seed_source_object(seed, "raw/request/miss-ch-rows.gz", status="source_missing", age_seconds=900.0)
    b_direct_ch_rows = build_batch_id_from_manifest_id("direct-miss-ch-rows")
    b_direct_ch_rows_uuid = publication_batch_uuid(seed.sid, "request", "1", b_direct_ch_rows)
    seed.control.put_batch_manifest(
        BatchManifest(
            b_direct_ch_rows,
            seed.sid,
            "request",
            "1",
            "sha256:mc",
            5,
            PublicationStatus.PENDING,
            source_keys=("raw/request/miss-ch-rows.gz",),
        )
    )
    # 3. Archive orphan with one source_missing source and one acknowledged source -> auto-abandoned.
    seed.archive("arch-miss", "request", age_hours=2)
    seed.archive("arch-rep", "request", state="source_deleted", age_hours=1)
    seed.source("arch-miss", "raw/request/am-1.gz", status="source_missing", owner_manifest=None)
    seed.source("arch-miss", "raw/request/am-2.gz", status="acknowledged", owner_manifest="arch-rep")
    b_arch_miss = publication_batch_id("arch-miss", "request", "request")
    seed.publication(b_arch_miss, "request", status="pending", age_hours=2)
    # 4. Archive orphan with one source_missing source and one discovered (still retrying) source -> kept pending.
    seed.archive("arch-partial", "request", age_hours=2)
    seed.source("arch-partial", "raw/request/ap-1.gz", status="source_missing", owner_manifest=None)
    seed.source("arch-partial", "raw/request/ap-2.gz", status="discovered", owner_manifest=None)
    b_arch_partial = publication_batch_id("arch-partial", "request", "request")
    seed.publication(b_arch_partial, "request", status="pending", age_hours=2)

    with seed.control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '15 minutes' "
            "WHERE service_id = %s",
            (seed.sid,),
        )

    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, uid: uid != b_direct_ch_rows_uuid,
    )
    dry = reaper.reap(seed.sid, apply=False, grace_seconds=300.0)
    assert set(dry.abandoned) == {b_direct_missing, b_arch_miss}
    assert dry.abandoned_applied == 0
    assert seed.status(b_direct_missing) == "pending" and seed.status(b_arch_miss) == "pending"

    applied = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert set(applied.abandoned) == {b_direct_missing, b_arch_miss}
    assert applied.abandoned_applied == 2
    assert seed.status(b_direct_missing) == "abandoned"
    assert seed.status(b_arch_miss) == "abandoned"
    assert seed.status(b_direct_ch_rows) == "pending"
    assert seed.status(b_arch_partial) == "pending"
    assert applied.kept.get("clickhouse_rows_present", 0) == 1
    assert applied.kept.get("sources_not_republished", 0) == 1


def test_cli_paginates_pending_cursor_to_completion_and_closes_clickhouse_clients(seed, monkeypatch, capsys) -> None:
    keys = [f"raw/request/cli-p-{i}.gz" for i in range(3)]
    batches: list[str] = []
    for i, key in enumerate(keys):
        _seed_source_object(seed, key, status="appended", age_seconds=7200)
        bid = build_batch_id_from_manifest_id(f"cli-pend-{i}")
        batches.append(bid)
        seed.control.put_batch_manifest(
            BatchManifest(
                bid, seed.sid, "request", "1", f"sha256:cp{i}", 1, PublicationStatus.PENDING, source_keys=(key,)
            )
        )
    with seed.control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '2 hours' "
            "WHERE service_id = %s",
            (seed.sid,),
        )

    vis_client = MagicMock()
    zero_client = MagicMock()
    vis_fn = lambda _s, _u: set()  # noqa: E731
    vis_fn._clickhouse_client = vis_client  # type: ignore[attr-defined]
    zero_fn = lambda _s, _d, _u: True  # noqa: E731
    zero_fn._clickhouse_client = zero_client  # type: ignore[attr-defined]
    monkeypatch.setattr(publication_reaper, "_visible_receipts_from_environment", lambda: vis_fn)
    monkeypatch.setattr(publication_reaper, "_zero_rows_checker_from_environment", lambda: zero_fn)

    assert publication_reaper.main(["--service-id", seed.sid, "--page-size", "2", "--apply"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["complete"] is True
    assert report["applied"] == 3
    assert all(seed.status(bid) == "superseded" for bid in batches)
    vis_client.close.assert_called_once()
    zero_client.close.assert_called_once()


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_batches_by_domain_and_fails_closed() -> None:
    from uuid import UUID

    req_uuids = {str(UUID(int=i + 1)) for i in range(25)}
    rum_uuids = {str(UUID(int=100 + i + 1)) for i in range(25)}
    present_req = sorted(req_uuids)[:2]
    present_rum = sorted(rum_uuids)[:1]
    calls: list[tuple[str, dict | None]] = []

    class _BatchClient:
        def execute(self, sql: str, params: dict | None = None):
            calls.append((sql, params))
            if "`request_facts`" in sql:
                return [{"batch_id_str": bid} for bid in present_req]
            if "`rum_vitals_facts`" in sql:
                return [{"batch_id_str": bid} for bid in present_rum]
            return []

    checker = publication_reaper.clickhouse_batch_has_no_rows(_BatchClient())
    empty = checker.batch("svc-b", {"request": req_uuids, "rum_vitals": rum_uuids})  # type: ignore[attr-defined]
    assert len(calls) == 14
    for sql, params in calls:
        assert "SELECT toString(batch_id) AS batch_id_str FROM (SELECT DISTINCT batch_id FROM `" in sql
        assert "PREWHERE service_id={service_id:String} AND batch_id IN {batch_ids:Array(UUID)}" in sql
        assert params is not None and params["service_id"] == "svc-b"
        assert "batch_ids" in params
        assert not any(bid in sql for bid in (req_uuids | rum_uuids))
    assert empty == frozenset((req_uuids | rum_uuids) - set(present_req) - set(present_rum))

    # Unknown domain fails closed without issuing a query.
    calls.clear()
    assert checker.batch("svc-b", {"unknown_domain": {str(UUID(int=999))}}) == frozenset()  # type: ignore[attr-defined]
    assert calls == []

    # Malformed / legacy mock responses fail closed for that chunk (zero UUIDs claimed empty).
    for bad_response in (
        None,
        MagicMock(),
        [{"row_count": 0}],
        [{"batch_id": str(UUID(int=1))}],
        [{"batch_id_str": 123}],
        ["not-a-dict"],
    ):
        bad_client = MagicMock()
        bad_client.execute.return_value = bad_response
        bad_checker = publication_reaper.clickhouse_batch_has_no_rows(bad_client)
        assert bad_checker.batch("svc-b", {"request": {str(UUID(int=1))}}) == frozenset()  # type: ignore[attr-defined]

    # Query error inside PublicationReaper fails closed without superseding/abandoning.
    err_client = MagicMock()
    err_client.execute.side_effect = RuntimeError("ch timeout")
    err_checker = publication_reaper.clickhouse_batch_has_no_rows(err_client)
    reaper = PublicationReaper(control=MagicMock(), visible_receipts=_no_receipts, zero_rows_checker=err_checker)
    assert reaper._zero_rows_for_batches("svc-b", [("b1", "request", "1")]) == (set(), set())


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_dual_write_checks_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import UUID

    b1, b2, b3 = (str(UUID(int=i)) for i in (1, 2, 3))
    calls: list[tuple[str, str, dict | None]] = []
    single_counts = {"request_aggregates": 0, "request_aggregates_v2": 0}
    batch_present: dict[str, set[str]] = {"request_aggregates": {b1}, "request_aggregates_v2": {b2}}
    override: dict[str, object] = {}

    class _Client:
        def execute(self, sql: str, params: dict | None = None):
            table = sql.split("`")[1]
            calls.append((table, sql, params))
            if "SELECT count() AS row_count" in sql:
                if table in override:
                    return override[table]
                return [{"row_count": single_counts[table]}]
            if table in override:
                return override[table]
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": bid} for bid in sorted(batch_present[table]) if bid in raw_ids]

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())

    monkeypatch.delenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", raising=False)
    assert checker("svc-b", "request_aggregate", b3) is True
    assert [t for t, _, _ in calls] == ["request_aggregates"]
    calls.clear()
    assert checker.batch("svc-b", {"request_aggregate": {b1, b2, b3}}) == frozenset({b2, b3})  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["request_aggregates"]
    assert (
        "PREWHERE service_id={service_id:String} AND dimension IN ('cache', 'status') "
        "AND batch_id IN {batch_ids:Array(UUID)}"
    ) in calls[0][1]
    assert not any(bid in calls[0][1] for bid in (b1, b2, b3))

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "1")
    calls.clear()
    assert checker("svc-b", "request_aggregate", b3) is True
    assert [t for t, _, _ in calls] == ["request_aggregates_v2", "request_aggregates"]

    calls.clear()
    single_counts["request_aggregates_v2"] = 4
    assert checker("svc-b", "request_aggregate", b3) is False
    assert [t for t, _, _ in calls] == ["request_aggregates_v2"]

    calls.clear()
    single_counts.update(request_aggregates_v2=0, request_aggregates=2)
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker("svc-b", "request_aggregate", b3) is False
    assert [t for t, _, _ in calls] == ["request_aggregates_v2", "request_aggregates"]

    single_counts["request_aggregates"] = 0
    for bad_table, checked in (("request_aggregates_v2", 1), ("request_aggregates", 2)):
        calls.clear()
        override = {bad_table: [{"row_count": "bad"}]}
        checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
        assert checker("svc-b", "request_aggregate", b3) is False
        assert [t for t, _, _ in calls] == ["request_aggregates_v2", "request_aggregates"][:checked]

    override = {}
    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-b", {"request_aggregate": {b1, b2, b3}}) == frozenset({b3})  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["request_aggregates_v2", "request_aggregates"]
    assert calls[1][2] is not None
    assert b2 not in calls[1][2]["batch_ids"]
    assert b1 in calls[1][2]["batch_ids"] and b3 in calls[1][2]["batch_ids"]

    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-b", {"request_aggregate": {b1}}) == frozenset()  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["request_aggregates_v2", "request_aggregates"]

    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-b", {"request_aggregate": {b2}}) == frozenset()  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["request_aggregates_v2"]

    for bad_table, checked in (("request_aggregates_v2", 1), ("request_aggregates", 2)):
        calls.clear()
        override = {bad_table: [{"row_count": 0}]}
        checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
        assert checker.batch("svc-b", {"request_aggregate": {b1, b3}}) == frozenset()  # type: ignore[attr-defined]
        assert [t for t, _, _ in calls] == ["request_aggregates_v2", "request_aggregates"][:checked]


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_request_facts_dual_write_checks_v1_and_v2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import UUID

    b1, b2, b3 = (str(UUID(int=i)) for i in (1, 2, 3))
    calls: list[tuple[str, str]] = []
    single_counts = {"request_facts": 0, "request_facts_v2": 0}
    batch_present: dict[str, set[str]] = {"request_facts": {b1}, "request_facts_v2": {b2}}

    class _Client:
        def execute(self, sql: str, params: dict | None = None):
            table = sql.split("`")[1]
            calls.append((table, sql))
            if "SELECT count() AS row_count" in sql:
                return [{"row_count": single_counts[table]}]
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": bid} for bid in sorted(batch_present[table]) if bid in raw_ids]

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    assert checker("svc-r", "request", b3) is True
    assert [t for t, _ in calls] == ["request_facts"]

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
    calls.clear()
    assert checker("svc-r", "request", b3) is True
    assert [t for t, _ in calls] == ["request_facts_v2", "request_facts"]

    calls.clear()
    single_counts["request_facts_v2"] = 3
    assert checker("svc-r", "request", b3) is False
    assert [t for t, _ in calls] == ["request_facts_v2"]

    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-r", {"request": {b1, b2, b3}}) == frozenset({b3})  # type: ignore[attr-defined]
    assert [t for t, _ in calls] == ["request_facts_v2", "request_facts"]


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_perf_dims_dual_write_checks_v1_and_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import UUID

    b1, b2, b3 = (str(UUID(int=i)) for i in (1, 2, 3))
    calls: list[tuple[str, str, dict | None]] = []
    single_counts = {"performance_minute_dimensions": 0, "performance_minute_dimensions_v2": 0}
    batch_present: dict[str, set[str]] = {
        "performance_minute_dimensions": {b1},
        "performance_minute_dimensions_v2": {b2},
    }
    override: dict[str, object] = {}

    class _Client:
        def execute(self, sql: str, params: dict | None = None):
            table = sql.split("`")[1]
            calls.append((table, sql, params))
            if "SELECT count() AS row_count" in sql:
                if table in override:
                    return override[table]
                return [{"row_count": single_counts[table]}]
            if table in override:
                return override[table]
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": bid} for bid in sorted(batch_present[table]) if bid in raw_ids]

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())

    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", raising=False)
    assert checker("svc-b", "performance_dimensions", b3) is True
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions"]
    calls.clear()
    assert checker.batch("svc-b", {"performance_dimensions": {b1, b2, b3}}) == frozenset({b2, b3})  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions"]

    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "1")
    calls.clear()
    assert checker("svc-b", "performance_dimensions", b3) is True
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2", "performance_minute_dimensions"]

    calls.clear()
    single_counts["performance_minute_dimensions_v2"] = 4
    assert checker("svc-b", "performance_dimensions", b3) is False
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2"]

    calls.clear()
    single_counts.update(performance_minute_dimensions_v2=0, performance_minute_dimensions=2)
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker("svc-b", "performance_dimensions", b3) is False
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2", "performance_minute_dimensions"]

    single_counts["performance_minute_dimensions"] = 0
    for bad_table, checked in (("performance_minute_dimensions_v2", 1), ("performance_minute_dimensions", 2)):
        calls.clear()
        override = {bad_table: [{"row_count": "bad"}]}
        checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
        assert checker("svc-b", "performance_dimensions", b3) is False
        assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2", "performance_minute_dimensions"][
            :checked
        ]

    override = {}
    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-b", {"performance_dimensions": {b1, b2, b3}}) == frozenset({b3})  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2", "performance_minute_dimensions"]
    assert calls[1][2] is not None
    assert b2 not in calls[1][2]["batch_ids"]
    assert b1 in calls[1][2]["batch_ids"] and b3 in calls[1][2]["batch_ids"]

    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-b", {"performance_dimensions": {b1}}) == frozenset()  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2", "performance_minute_dimensions"]

    calls.clear()
    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker.batch("svc-b", {"performance_dimensions": {b2}}) == frozenset()  # type: ignore[attr-defined]
    assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2"]

    for bad_table, checked in (("performance_minute_dimensions_v2", 1), ("performance_minute_dimensions", 2)):
        calls.clear()
        override = {bad_table: [{"row_count": 0}]}
        checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
        assert checker.batch("svc-b", {"performance_dimensions": {b1, b3}}) == frozenset()  # type: ignore[attr-defined]
        assert [t for t, _, _ in calls] == ["performance_minute_dimensions_v2", "performance_minute_dimensions"][
            :checked
        ]


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_covers_assets_rollup_domains() -> None:
    from uuid import UUID

    b1 = str(UUID(int=10))
    calls: list[tuple[str, str]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None):  # noqa: ARG002
            table = sql.split("`")[1]
            calls.append((table, sql))
            return [{"row_count": 0}]

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    assert checker("svc-a", "assets_dims", b1) is True
    assert checker("svc-a", "assets_hotspots", b1) is True
    assert [t for t, _ in calls] == ["assets_minute_dims", "assets_minute_hotspots"]
    assert publication_reaper._PUBLICATION_SOURCE_DOMAINS["assets_dims"] == ("request",)
    assert publication_reaper._PUBLICATION_SOURCE_DOMAINS["assets_hotspots"] == ("request",)


def test_reaper_batches_source_statuses_for_keys_per_source_domain_group(seed, monkeypatch: pytest.MonkeyPatch) -> None:
    batches: list[str] = []
    for i in range(5):
        req_key = f"raw/request/batch-k-{i}.gz"
        _seed_source_object(seed, req_key, domain="request", status="appended", age_seconds=1200.0)
        b_req = build_batch_id_from_manifest_id(f"batch-req-{i}")
        batches.append(b_req)
        seed.control.put_batch_manifest(
            BatchManifest(
                b_req, seed.sid, "request", "1", f"sha256:br{i}", 2, PublicationStatus.PENDING, source_keys=(req_key,)
            )
        )
        rum_key = f"raw/rum/batch-k-{i}.gz"
        _seed_source_object(seed, rum_key, domain="rum_vitals", status="appended", age_seconds=1200.0)
        b_rum = build_batch_id_from_manifest_id(f"batch-rum-{i}")
        batches.append(b_rum)
        seed.control.put_batch_manifest(
            BatchManifest(
                b_rum,
                seed.sid,
                "rum_vitals",
                "1",
                f"sha256:bu{i}",
                2,
                PublicationStatus.PENDING,
                source_keys=(rum_key,),
            )
        )
    with seed.control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '20 minutes' "
            "WHERE service_id=%s",
            (seed.sid,),
        )

    status_calls: list[tuple[str, tuple[str, ...], list[str]]] = []
    orig = seed.control.source_statuses_for_keys

    def _spy(service_id: str, source_domains, object_keys):
        status_calls.append((service_id, tuple(source_domains), list(object_keys)))
        return orig(service_id, source_domains, object_keys)

    monkeypatch.setattr(seed.control, "source_statuses_for_keys", _spy)
    ch = MagicMock()
    ch.execute.return_value = []
    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=publication_reaper.clickhouse_batch_has_no_rows(ch),
    )
    res = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert set(res.superseded) == set(batches)
    assert len(status_calls) == 2
    assert {domains for _, domains, _ in status_calls} == {("request",), ("rum_vitals", "rum_errors")}
    assert len(ch.execute.call_args_list) == 4


def test_reaper_auto_abandons_aged_unindexed_direct_rum_manifests(seed) -> None:
    # Seed a settled durable RUM source so has_settled_durable_sources_before is True.
    _seed_source_object(seed, "raw/rum/settled-recent.gz", domain="rum_vitals", status="appended", age_seconds=7200.0)
    _seed_source_object(seed, "raw/rum/still-claimed.gz", domain="rum_errors", status="claimed", age_seconds=900.0)

    def _direct(name: str, keys: tuple[str, ...], *, age_expr: str) -> str:
        bid = build_batch_id_from_manifest_id(name)
        seed.control.put_batch_manifest(
            BatchManifest(
                bid, seed.sid, "rum_vitals", "1", f"sha256:{name}", 3, PublicationStatus.PENDING, source_keys=keys
            )
        )
        with seed.control.transaction() as conn:
            conn.execute(
                f"UPDATE high_scale_publication_manifests SET updated_at = clock_timestamp() - interval '{age_expr}' "
                "WHERE batch_id=%s",
                (bid,),
            )
        return bid

    # 1. >1h unindexed keys + 0 CH rows -> auto_abandoned
    b_aged_unindexed = _direct("rum-unidx-aged", ("raw/rum/pruned-a.gz", "raw/rum/pruned-b.gz"), age_expr="2 hours")
    # 2. <1h unindexed keys + 0 CH rows -> kept
    b_young_unindexed = _direct("rum-unidx-young", ("raw/rum/pruned-young.gz",), age_expr="20 minutes")
    # 3. >1h unindexed keys + CH rows present -> kept (clickhouse_rows_present)
    b_ch_present = _direct("rum-unidx-ch", ("raw/rum/pruned-ch.gz",), age_expr="2 hours")
    ch_present_uuid = publication_batch_uuid(seed.sid, "rum_vitals", "1", b_ch_present)
    # 4. >1h with 1 unindexed + 1 claimed -> kept (sources_not_republished)
    b_claimed = _direct("rum-unidx-claimed", ("raw/rum/pruned-mix.gz", "raw/rum/still-claimed.gz"), age_expr="2 hours")

    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, uid: uid != ch_present_uuid,
    )
    res = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert res.abandoned == (b_aged_unindexed,)
    assert res.abandoned_applied == 1
    assert seed.status(b_aged_unindexed) == "abandoned"
    assert seed.status(b_young_unindexed) == "pending"
    assert seed.status(b_ch_present) == "pending"
    assert seed.status(b_claimed) == "pending"
    assert res.kept.get("clickhouse_rows_present", 0) == 1
    assert res.kept.get("sources_not_republished", 0) == 2


def test_reaper_auto_abandons_expired_archive_orphans_and_reaps_pruned_legacy_direct(seed) -> None:
    # 1. Expired archive (>1h) whose source settled under manifest_id itself + 0 CH rows -> auto_abandoned.
    seed.archive("exp-old", "request", state="source_deleted", age_hours=2)
    seed.source("exp-old", "raw/request/exp-old.gz", status="source_deleted", owner_manifest="exp-old")
    b_exp_old = publication_batch_id("exp-old", "request", "request")
    seed.publication(b_exp_old, "request", status="pending", age_hours=2)

    # Expired archive (<1h) -> kept.
    seed.archive("exp-young", "request", state="source_deleted", age_hours=0.3)
    seed.source("exp-young", "raw/request/exp-young.gz", status="source_deleted", owner_manifest="exp-young")
    b_exp_young = publication_batch_id("exp-young", "request", "request")
    seed.publication(b_exp_young, "request", status="pending", age_hours=0.3)

    # Expired archive (>1h) with CH rows present -> kept.
    seed.archive("exp-ch", "request", state="source_deleted", age_hours=2)
    seed.source("exp-ch", "raw/request/exp-ch.gz", status="source_deleted", owner_manifest="exp-ch")
    b_exp_ch = publication_batch_id("exp-ch", "request", "request")
    seed.publication(b_exp_ch, "request", status="pending", age_hours=2)
    b_exp_ch_uuid = publication_batch_uuid(seed.sid, "request", "1", b_exp_ch)

    # Non-expired archive (>1h) whose source settled under itself -> kept.
    seed.archive("unexp-own", "request", state="source_deleted", age_hours=2)
    seed.source("unexp-own", "raw/request/unexp-own.gz", status="source_deleted", owner_manifest="unexp-own")
    b_unexp_own = publication_batch_id("unexp-own", "request", "request")
    seed.publication(b_unexp_own, "request", status="pending", age_hours=2)

    with seed.control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_archive_manifests SET archive_expired_at = clock_timestamp() - interval '1 day' "
            "WHERE manifest_id IN ('exp-old', 'exp-young', 'exp-ch')"
        )

    assert seed.control.expired_archive_manifest_ids(seed.sid, ["exp-old", "unexp-own", "missing"]) == frozenset(
        {"exp-old"}
    )

    # 2. Pruned >62d legacy source_keys=None row with newer durable sources + 0 active <= cutoff + 0 CH rows -> superseded.
    _seed_source_object(seed, "raw/request/newer-durable.gz", status="appended", age_seconds=3600.0)
    b_legacy_pruned = build_batch_id_from_manifest_id("legacy-pruned-65d")
    seed.publication(b_legacy_pruned, "request", status="pending", age_hours=65 * 24)

    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, uid: uid != b_exp_ch_uuid,
    )
    res = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)
    assert res.abandoned == (b_exp_old,)
    assert res.abandoned_applied == 1
    assert seed.status(b_exp_old) == "abandoned"
    assert seed.status(b_exp_young) == "pending"
    assert seed.status(b_exp_ch) == "pending"
    assert seed.status(b_unexp_own) == "pending"
    assert b_legacy_pruned in res.superseded
    assert seed.status(b_legacy_pruned) == "superseded"


@pytest.mark.no_postgres
def test_publication_reaper_drain_bounded_caps_pages_per_sweep() -> None:
    from datetime import UTC, datetime

    now = [1000.0]
    reaper = PublicationReaper(
        control=MagicMock(),
        visible_receipts=_no_receipts,
        interval_seconds=60.0,
        clock=lambda: now[0],
    )
    ts = datetime(2026, 12, 1, tzinfo=UTC)
    pages = [
        publication_reaper.ReapResult(
            (f"b{i}",),
            {},
            1,
            10,
            (ts, f"m{i}") if i < 6 else None,
            pending_cursor=(ts, f"p{i}") if i < 6 else None,
        )
        for i in range(7)
    ]
    call_idx = 0
    calls: list[dict[str, object]] = []

    def _fake_reap(service_id: str, **kwargs):
        nonlocal call_idx
        calls.append({"service_id": service_id, **kwargs})
        res = pages[call_idx]
        call_idx += 1
        return res

    reaper.reap = _fake_reap  # type: ignore[method-assign]

    first_drain = reaper.drain_bounded("svc-d", max_pages=5)
    assert first_drain is not None
    assert len(calls) == 5
    assert first_drain.applied == 5
    assert first_drain.cursor == (ts, "m4")
    assert first_drain.pending_cursor == (ts, "p4")
    assert reaper._next_interval["svc-d"] == 5.0

    # Throttled until catch-up interval elapses.
    now[0] = 1004.0
    assert reaper.drain_bounded("svc-d", max_pages=5) is None

    # Next drain picks up remaining 2 pages and stops once both cursors become None.
    now[0] = 1005.0
    second_drain = reaper.drain_bounded("svc-d", max_pages=5)
    assert second_drain is not None
    assert len(calls) == 7
    assert second_drain.applied == 2
    assert second_drain.cursor is None
    assert second_drain.pending_cursor is None


@pytest.mark.no_postgres
def test_publication_reaper_skips_archive_scan_when_zero_pending_publications() -> None:
    now = [1000.0]
    control = MagicMock()
    control.pending_publication_domains.return_value = ()
    control.committed_archive_manifests.side_effect = AssertionError(
        "committed_archive_manifests should not run when pending_publication_domains is empty"
    )
    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        interval_seconds=60.0,
        limit=2,
        clock=lambda: now[0],
    )

    res = reaper.drain_bounded("svc-idle", max_pages=5)
    assert res is not None
    assert res.cursor is None
    assert res.pending_cursor is None
    assert res.scanned == 0
    control.pending_publication_domains.assert_called_once_with("svc-idle")
    control.committed_archive_manifests.assert_not_called()
    assert reaper._cursor.get("svc-idle") is None
    assert reaper._next_interval["svc-idle"] == 60.0


class _ChdbParamClient:
    """Minimal ClickHouseClient-like wrapper over chdb.session with ``{name:Type}`` binding."""

    def __init__(self, session) -> None:
        self._session = session

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        import re

        bound = sql
        for name, value in (params or {}).items():

            def _sub(match: re.Match[str], val=value) -> str:
                ch_type = match.group(1)
                if ch_type.startswith("DateTime64") and hasattr(val, "strftime"):
                    ts = val.strftime("%Y-%m-%d %H:%M:%S.") + f"{val.microsecond // 1000:03d}"
                    return f"toDateTime64('{ts}', 3, 'UTC')"
                if ch_type in {"Array(UUID)", "Array(String)"}:
                    return str(val)
                escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
                if ch_type == "UUID":
                    return f"toUUID('{escaped}')"
                return f"'{escaped}'"

            bound = re.sub(rf"\{{{re.escape(name)}:([A-Za-z0-9_() ,']+)\}}", _sub, bound)
        raw = self._session.query(bound, "JSON")
        payload = json.loads(raw.bytes())
        int_cols = {col["name"] for col in payload.get("meta", []) if "Int" in col.get("type", "")}
        rows: list[dict] = []
        for row in payload.get("data", []):
            rows.append({k: int(v) if k in int_cols and isinstance(v, str) else v for k, v in row.items()})
        return rows


def _create_dup_orphan_chdb(session) -> None:
    session.query(
        "CREATE TABLE high_scale_batch_publications ("
        "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
        "generation String, batch_digest String, expected_rows UInt64, visible_rows UInt64, "
        "quorum_acked UInt8, publication_state Enum8('pending' = 1, 'visible' = 2), "
        "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
        ") ENGINE = ReplacingMergeTree(manifest_version) "
        "ORDER BY (service_id, domain, generation, batch_id)"
    )
    session.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_id UUID, "
        "event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2)"
        ") ENGINE = MergeTree "
        "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    session.query(
        "CREATE TABLE request_facts_v2 ("
        "service_id LowCardinality(String), event_id UUID, "
        "event_timestamp DateTime64(3, 'UTC'), batch_id UUID"
        ") ENGINE = MergeTree "
        "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )


@pytest.mark.no_postgres
def test_duplicate_orphan_checker_chdb_verifies_receipts_rows_and_fence(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import UUID

    from backend.high_scale._common import visible_publication_fence_sql

    chdb = pytest.importorskip("chdb.session")
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)

    session = chdb.Session()
    try:
        for table in ("high_scale_batch_publications", "request_facts", "request_facts_v2"):
            session.query(f"DROP TABLE IF EXISTS {table}")
        _create_dup_orphan_chdb(session)
        b_vis_1, b_vis_2, b_other_svc, b_other_pend = (str(UUID(int=i)) for i in (1, 2, 3, 4))
        b_dup_ok, b_missing_one, b_only_in_pend, b_only_other_svc = (str(UUID(int=i)) for i in (10, 11, 12, 13))
        b_nil_eid, b_vis_receipt, b_vis_rows, b_quorum = (str(UUID(int=i)) for i in (14, 15, 16, 17))
        b_unmerged_vis, b_ever_vis, b_no_receipt, b_too_big = (str(UUID(int=i)) for i in (18, 19, 20, 21))
        b_self_only, b_row_vis_rcpt_pend, b_bad_v2 = (str(UUID(int=i)) for i in (22, 23, 24))
        b_v2_empty = str(UUID(int=25))

        e1, e2, e3, e4, e5, e6 = (str(UUID(int=100 + i)) for i in range(6))
        e_nil = "00000000-0000-0000-0000-000000000000"
        ts = "2026-12-01 12:00:00.000"

        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_vis_1}', 'svc-a', 'request', '1', 'd', 2, 2, 1, 'visible', 1, '{ts}'), "
            f"('{b_vis_2}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, '{ts}'), "
            f"('{b_other_svc}', 'svc-b', 'request', '1', 'd', 1, 1, 1, 'visible', 1, '{ts}'), "
            f"('{b_other_pend}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_row_vis_rcpt_pend}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_dup_ok}', 'svc-a', 'request', '1', 'd', 2, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_missing_one}', 'svc-a', 'request', '1', 'd', 2, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_only_in_pend}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_only_other_svc}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_nil_eid}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_vis_receipt}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, '{ts}'), "
            f"('{b_vis_rows}', 'svc-a', 'request', '1', 'd', 1, 1, 0, 'pending', 1, '{ts}'), "
            f"('{b_quorum}', 'svc-a', 'request', '1', 'd', 1, 0, 1, 'pending', 1, '{ts}'), "
            f"('{b_unmerged_vis}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_ever_vis}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, '{ts}'), "
            f"('{b_too_big}', 'svc-a', 'request', '1', 'd', 3, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_self_only}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_bad_v2}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_v2_empty}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}')"
        )
        # Separate INSERT so ReplacingMergeTree holds both versions as unmerged parts.
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_unmerged_vis}', 'svc-a', 'request', '1', 'd', 1, 1, 1, 'visible', 2, '{ts}'), "
            f"('{b_ever_vis}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 2, '{ts}')"
        )

        # Visible batches hold e1, e2 (in b_vis_1), e3 (in b_vis_2), e_nil (even nil in visible must not allow nil orphan).
        # Pending-only e4 lives in b_other_pend (and in b_row_vis_rcpt_pend with row publication_state='visible').
        # Cross-service e5 lives only in svc-b visible batch.
        # Unmatched e6 exists nowhere else.
        session.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-a', '{e1}', '{ts}', '{b_vis_1}', 'visible'), "
            f"('svc-a', '{e2}', '{ts}', '{b_vis_1}', 'visible'), "
            f"('svc-a', '{e3}', '{ts}', '{b_vis_2}', 'visible'), "
            f"('svc-a', '{e_nil}', '{ts}', '{b_vis_1}', 'visible'), "
            f"('svc-a', '{e4}', '{ts}', '{b_other_pend}', 'pending'), "
            f"('svc-a', '{e4}', '{ts}', '{b_row_vis_rcpt_pend}', 'visible'), "
            f"('svc-b', '{e5}', '{ts}', '{b_other_svc}', 'visible'), "
            # (a) 100% duplicated across two different visible batches (e1 in b_vis_1, e3 in b_vis_2).
            f"('svc-a', '{e1}', '{ts}', '{b_dup_ok}', 'pending'), "
            f"('svc-a', '{e3}', '{ts}', '{b_dup_ok}', 'pending'), "
            # (b) Even 1 missing/unmatched event_id.
            f"('svc-a', '{e1}', '{ts}', '{b_missing_one}', 'pending'), "
            f"('svc-a', '{e6}', '{ts}', '{b_missing_one}', 'pending'), "
            # Present only in non-visible batches (including row='visible' with receipt='pending').
            f"('svc-a', '{e4}', '{ts}', '{b_only_in_pend}', 'pending'), "
            # Present only in another service_id's visible batch.
            f"('svc-a', '{e5}', '{ts}', '{b_only_other_svc}', 'pending'), "
            # (c) Nil UUID event_id.
            f"('svc-a', '{e_nil}', '{ts}', '{b_nil_eid}', 'pending'), "
            # Receipt guards.
            f"('svc-a', '{e1}', '{ts}', '{b_vis_receipt}', 'pending'), "
            f"('svc-a', '{e1}', '{ts}', '{b_vis_rows}', 'pending'), "
            f"('svc-a', '{e1}', '{ts}', '{b_quorum}', 'pending'), "
            f"('svc-a', '{e1}', '{ts}', '{b_unmerged_vis}', 'pending'), "
            f"('svc-a', '{e1}', '{ts}', '{b_ever_vis}', 'pending'), "
            f"('svc-a', '{e1}', '{ts}', '{b_no_receipt}', 'pending'), "
            # Bounded row count (3 > max_rows=2).
            f"('svc-a', '{e1}', '{ts}', '{b_too_big}', 'pending'), "
            f"('svc-a', '{e2}', '{ts}', '{b_too_big}', 'pending'), "
            f"('svc-a', '{e3}', '{ts}', '{b_too_big}', 'pending'), "
            # Self-match only (no other batch holds e6).
            f"('svc-a', '{e6}', '{ts}', '{b_self_only}', 'pending'), "
            # Dual-write cases: v1 duplicated, v2 unmatched vs v2 empty.
            f"('svc-a', '{e1}', '{ts}', '{b_bad_v2}', 'pending'), "
            f"('svc-a', '{e1}', '{ts}', '{b_v2_empty}', 'pending')"
        )
        session.query(
            "INSERT INTO request_facts_v2 VALUES "
            f"('svc-a', '{e1}', '{ts}', '{b_vis_1}'), "
            f"('svc-a', '{e1}', '{ts}', '{b_bad_v2}'), "
            f"('svc-a', '{e6}', '{ts}', '{b_bad_v2}')"
        )

        client = _ChdbParamClient(session)
        checker = publication_reaper.clickhouse_batch_is_duplicate_orphan(client, max_rows=2)

        assert checker("svc-a", "request", "1", b_dup_ok) is True
        assert checker("svc-a", "request", "1", b_missing_one) is False
        assert checker("svc-a", "request", "1", b_only_in_pend) is False
        assert checker("svc-a", "request", "1", b_only_other_svc) is False
        assert checker("svc-a", "request", "1", b_nil_eid) is False
        assert checker("svc-a", "request", "1", b_vis_receipt) is False
        assert checker("svc-a", "request", "1", b_vis_rows) is False
        assert checker("svc-a", "request", "1", b_quorum) is False
        assert checker("svc-a", "request", "1", b_unmerged_vis) is False
        assert checker("svc-a", "request", "1", b_ever_vis) is False
        assert checker("svc-a", "request", "1", b_no_receipt) is False
        assert checker("svc-a", "request", "1", b_too_big) is False
        assert checker("svc-a", "request", "1", b_self_only) is False
        # Wrong generation fails closed (receipt not found for generation '2').
        assert checker("svc-a", "request", "2", b_dup_ok) is False
        # (d) Non-request dataset fails closed without touching ClickHouse.
        assert checker("svc-a", "rum_vitals", "1", b_dup_ok) is False
        assert checker("svc-a", "request_aggregate", "1", b_dup_ok) is False
        assert checker("svc-a", "cmcd", "1", b_dup_ok) is False
        # Dual-write checks both request_facts and request_facts_v2.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
        assert checker("svc-a", "request", "1", b_v2_empty) is True
        assert checker("svc-a", "request", "1", b_bad_v2) is False
        assert checker("svc-a", "request", "1", b_dup_ok) is True

        # Verify SQL injection / invalid UUID rejected.
        with pytest.raises(ValueError):
            checker("svc-a", "request", "1", "x') OR 1=1 --")

        # Verify visible publication fence still hides b_dup_ok rows completely (never double-counted).
        v1_fence = visible_publication_fence_sql("request", table="request_facts")
        v1_visible = client.execute(
            f"SELECT toString(batch_id) AS bid FROM request_facts WHERE service_id={{service_id:String}} AND {v1_fence}",
            {"service_id": "svc-a"},
        )
        assert b_dup_ok not in {r["bid"] for r in v1_visible}
        assert {r["bid"] for r in v1_visible} == {b_vis_1, b_vis_2}
        assert len(v1_visible) == 4  # e1, e2, e_nil from b_vis_1 + e3 from b_vis_2

        v2_fence = visible_publication_fence_sql("request", table="request_facts_v2")
        v2_visible = client.execute(
            "SELECT toString(batch_id) AS bid FROM request_facts_v2 "
            f"WHERE service_id={{service_id:String}} AND {v2_fence}",
            {"service_id": "svc-a"},
        )
        assert [r["bid"] for r in v2_visible] == [b_vis_1]
    finally:
        for table in ("high_scale_batch_publications", "request_facts", "request_facts_v2"):
            session.query(f"DROP TABLE IF EXISTS {table}")
        session.close()


@pytest.mark.no_postgres
def test_duplicate_orphan_checker_chdb_rejects_null_and_empty_string_event_ids() -> None:
    from uuid import UUID

    chdb = pytest.importorskip("chdb.session")
    session = chdb.Session()
    try:
        for table in ("high_scale_batch_publications", "request_facts"):
            session.query(f"DROP TABLE IF EXISTS {table}")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
            "generation String, batch_digest String, expected_rows UInt64, visible_rows UInt64, "
            "quorum_acked UInt8, publication_state Enum8('pending' = 1, 'visible' = 2), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) "
            "ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_id Nullable(String), "
            "event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2)"
            ") ENGINE = MergeTree "
            "ORDER BY (service_id, event_timestamp)"
        )
        b_vis, b_null, b_empty, b_blank = (str(UUID(int=i)) for i in (1, 2, 3, 4))
        ts = "2026-12-01 12:00:00.000"
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_vis}', 'svc-a', 'request', '1', 'd', 3, 3, 1, 'visible', 1, '{ts}'), "
            f"('{b_null}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_empty}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}'), "
            f"('{b_blank}', 'svc-a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '{ts}')"
        )
        session.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-a', NULL, '{ts}', '{b_vis}', 'visible'), "
            f"('svc-a', '', '{ts}', '{b_vis}', 'visible'), "
            f"('svc-a', '   ', '{ts}', '{b_vis}', 'visible'), "
            f"('svc-a', NULL, '{ts}', '{b_null}', 'pending'), "
            f"('svc-a', '', '{ts}', '{b_empty}', 'pending'), "
            f"('svc-a', '   ', '{ts}', '{b_blank}', 'pending')"
        )
        checker = publication_reaper.clickhouse_batch_is_duplicate_orphan(_ChdbParamClient(session))
        assert checker("svc-a", "request", "1", b_null) is False
        assert checker("svc-a", "request", "1", b_empty) is False
        assert checker("svc-a", "request", "1", b_blank) is False
    finally:
        for table in ("high_scale_batch_publications", "request_facts"):
            session.query(f"DROP TABLE IF EXISTS {table}")
        session.close()


@pytest.mark.no_postgres
def test_duplicate_orphan_checker_fails_closed_on_bad_responses_and_errors() -> None:
    from uuid import UUID

    uid = str(UUID(int=42))
    valid_receipt = [
        {
            "receipt_rows": 1,
            "visible_receipt_rows": 0,
            "latest_publication_state": "pending",
            "latest_visible_rows": 0,
            "latest_quorum_acked": 0,
        }
    ]
    valid_stats = [{"total_rows": 2, "invalid_rows": 0}]

    # Non-request domain makes zero ClickHouse calls.
    spy = MagicMock()
    checker = publication_reaper.clickhouse_batch_is_duplicate_orphan(spy)
    assert checker("svc-a", "rum_vitals", "1", uid) is False
    spy.execute.assert_not_called()

    bad_sequences = [
        [[]],
        [
            [
                {
                    "receipt_rows": True,
                    "visible_receipt_rows": 0,
                    "latest_publication_state": "pending",
                    "latest_visible_rows": 0,
                    "latest_quorum_acked": 0,
                }
            ]
        ],
        [
            [
                {
                    "receipt_rows": "1",
                    "visible_receipt_rows": 0,
                    "latest_publication_state": "pending",
                    "latest_visible_rows": 0,
                    "latest_quorum_acked": 0,
                }
            ]
        ],
        [valid_receipt, [{"total_rows": 0, "invalid_rows": 0}]],
        [valid_receipt, [{"total_rows": "2", "invalid_rows": 0}]],
        [valid_receipt, valid_stats, [{"orphan_rows": 1, "unmatched_rows": 0}]],  # TOCTOU mismatch
        [valid_receipt, valid_stats, [{"orphan_rows": 2, "unmatched_rows": "0"}]],
        [valid_receipt, valid_stats, None],
    ]
    for seq in bad_sequences:
        client = MagicMock()
        client.execute.side_effect = seq
        assert publication_reaper.clickhouse_batch_is_duplicate_orphan(client)("svc-a", "request", "1", uid) is False


@pytest.mark.no_postgres
def test_duplicate_orphan_checker_uses_literal_bounds_and_skips_bounds_cte() -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import UUID

    uid = str(UUID(int=55))
    min_ts_str = "2026-12-28 06:10:17.843"
    max_ts_str = "2026-12-28 06:10:35.908"
    calls: list[tuple[str, dict]] = []

    class _Client:
        def __init__(self) -> None:
            self.n = 0

        def execute(self, sql: str, params: dict | None = None):
            calls.append((sql, dict(params or {})))
            self.n += 1
            if self.n == 1:
                return [
                    {
                        "receipt_rows": 1,
                        "visible_receipt_rows": 0,
                        "latest_publication_state": "pending",
                        "latest_visible_rows": 0,
                        "latest_quorum_acked": 0,
                    }
                ]
            if self.n == 2:
                return [{"total_rows": 2, "invalid_rows": 0, "min_ts": min_ts_str, "max_ts": max_ts_str}]
            return [{"orphan_rows": 2, "unmatched_rows": 0}]

    assert publication_reaper.clickhouse_batch_is_duplicate_orphan(_Client())("svc-a", "request", "1", uid) is True
    assert len(calls) == 3
    stats_sql = calls[1][0]
    assert "min(event_timestamp) AS min_ts, max(event_timestamp) AS max_ts" in stats_sql
    check_sql, check_params = calls[2]
    assert "bounds AS (" not in check_sql
    assert "INTERVAL 1 DAY" not in check_sql
    assert "event_timestamp >= {orphan_min_ts:DateTime64(3, 'UTC')}" in check_sql
    assert "event_timestamp <= {orphan_max_ts:DateTime64(3, 'UTC')}" in check_sql
    assert "event_timestamp >= {win_min_ts:DateTime64(3, 'UTC')}" in check_sql
    assert "event_timestamp <= {win_max_ts:DateTime64(3, 'UTC')}" in check_sql
    assert check_params["orphan_min_ts"] == datetime(2026, 12, 28, 6, 10, 17, 843000, tzinfo=UTC)
    assert check_params["orphan_max_ts"] == datetime(2026, 12, 28, 6, 10, 35, 908000, tzinfo=UTC)
    assert check_params["win_min_ts"] == check_params["orphan_min_ts"] - timedelta(seconds=1)
    assert check_params["win_max_ts"] == check_params["orphan_max_ts"] + timedelta(seconds=1)


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_caches_frozen_v1_empty_and_backs_off_unindexed_timeouts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace
    from uuid import UUID

    from backend.core.clickhouse.constants import ClickHouseError

    b_empty, b_present = str(UUID(int=71)), str(UUID(int=72))
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "false")
    calls: list[tuple[str, object]] = []
    now = 10.0
    monkeypatch.setattr(publication_reaper.time, "monotonic", lambda: now)

    class _RealLikeClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict | None = None, *, settings=None):
            calls.append((sql, settings))
            if "system.data_skipping_indices" in sql:
                return [{"table": "request_aggregates_v2"}]
            if "`request_aggregates_v2`" in sql:
                return []
            if "`request_aggregates`" in sql:
                raw_ids = (params or {}).get("batch_ids", "")
                return [{"batch_id_str": b_present}] if b_present in raw_ids else []
            return []

    checker = publication_reaper.clickhouse_batch_has_no_rows(_RealLikeClient())
    assert checker.batch("svc-f", {"request_aggregate": {b_empty, b_present}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    v1_calls = [(s, st) for s, st in calls if "`request_aggregates`" in s]
    assert len(v1_calls) == 1
    assert v1_calls[0][1] == {"max_execution_time": "120"}
    v2_calls = [(s, st) for s, st in calls if "`request_aggregates_v2`" in s]
    assert len(v2_calls) == 1
    assert v2_calls[0][1] is None

    # Second call skips frozen request_aggregates for b_empty entirely.
    calls.clear()
    assert checker.batch("svc-f", {"request_aggregate": {b_empty}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert [s for s, _ in calls if "`request_aggregates`" in s] == []

    # When HIGH_SCALE_AGG_V1_WRITE=true, frozen cache is bypassed.
    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "true")
    calls.clear()
    assert checker.batch("svc-f", {"request_aggregate": {b_empty}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert len([s for s, _ in calls if "`request_aggregates`" in s]) == 1

    # Timeout on unindexed table enters backoff and fails closed without retrying immediately.
    timeout_calls = 0

    class _TimeoutClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict | None = None, *, settings=None):  # noqa: ARG002
            nonlocal timeout_calls
            if "system.data_skipping_indices" in sql:
                return [{"table": "request_aggregates_v2"}]
            if "`request_aggregates_v2`" in sql:
                return []
            timeout_calls += 1
            raise ClickHouseError("timeout", query_id="qid-reap", status_code=500, ch_code=159)

    timeout_checker = publication_reaper.clickhouse_batch_has_no_rows(_TimeoutClient())
    with pytest.raises(ClickHouseError):
        timeout_checker.batch("svc-t", {"request_aggregate": {b_empty}})  # type: ignore[attr-defined]
    assert timeout_calls == 1
    now = 100.0
    assert timeout_checker.batch("svc-t", {"request_aggregate": {b_empty}}) == frozenset()  # type: ignore[attr-defined]
    assert timeout_calls == 1
    now = 620.0
    with pytest.raises(ClickHouseError):
        timeout_checker.batch("svc-t", {"request_aggregate": {b_empty}})  # type: ignore[attr-defined]
    assert timeout_calls == 2


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_backs_off_slow_successful_scans(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import UUID

    b_empty, b_present = str(UUID(int=81)), str(UUID(int=82))
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    now = 100.0
    monkeypatch.setattr(publication_reaper.time, "monotonic", lambda: now)

    durations: list[float] = []
    calls = 0

    class _SlowClient:
        def execute(self, sql: str, params: dict | None = None, *, settings=None):  # noqa: ARG002
            nonlocal calls, now
            calls += 1
            now += durations.pop(0)
            if "row_count" in sql:
                return [{"row_count": 0}]
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": b_present}] if b_present in raw_ids else []

    checker = publication_reaper.clickhouse_batch_has_no_rows(_SlowClient())

    # 5.0s successful scan returns the real answer, then backs off for max(30, 5*10) = 50.0s.
    durations.append(5.0)
    assert checker.batch("svc-s", {"request": {b_empty, b_present}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert calls == 1
    assert now == 105.0

    # Inside the 50s backoff window (105 -> 154.9), skip query and fail closed.
    now = 154.0
    assert checker.batch("svc-s", {"request": {b_empty}}) == frozenset()  # type: ignore[attr-defined]
    assert calls == 1

    # Once expired (155.0), a 2.0s scan applies the 30.0s floor.
    now = 155.0
    durations.append(2.0)
    assert checker.batch("svc-s", {"request": {b_empty}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert calls == 2
    now = 186.0
    assert checker.batch("svc-s", {"request": {b_empty}}) == frozenset()  # type: ignore[attr-defined]
    assert calls == 2

    # A 45.0s scan caps backoff at 300.0s.
    now = 187.0
    durations.append(45.0)
    assert checker.batch("svc-s", {"request": {b_empty}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert calls == 3
    now = 531.0
    assert checker.batch("svc-s", {"request": {b_empty}}) == frozenset()  # type: ignore[attr-defined]
    assert calls == 3

    # A fast scan clears backoff; single-UUID has_no_rows shares the same slow-scan backoff.
    now = 532.0
    durations.append(0.1)
    assert checker.batch("svc-s", {"request": {b_empty}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert calls == 4
    durations.append(5.0)
    assert checker("svc-s", "request", b_empty) is True
    assert calls == 5
    now = 547.0
    assert checker("svc-s", "request", b_empty) is False
    assert calls == 5


@pytest.mark.no_postgres
def test_reaper_supersedes_duplicate_orphan_and_never_promotes_or_abandons(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    now = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    b_dup = "b-dup-req"
    b_dup_missing_src = "b-dup-src-missing"
    b_unmatched = "b-unmatched-req"
    b_rum = "b-rum-rows"

    control = MagicMock()
    control.pending_publication_domains.return_value = ("request", "rum_vitals")
    control.committed_archive_manifests.return_value = []
    control.publication_manifest_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains.return_value = {}
    control.pending_publication_manifests.return_value = [
        {
            "batch_id": b_dup,
            "domain": "request",
            "generation": "1",
            "expected_rows": 10,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": ("raw/req/1.gz",),
        },
        {
            "batch_id": b_dup_missing_src,
            "domain": "request",
            "generation": "1",
            "expected_rows": 5,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": ("raw/req/miss.gz",),
        },
        {
            "batch_id": b_unmatched,
            "domain": "request",
            "generation": "1",
            "expected_rows": 10,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": ("raw/req/2.gz",),
        },
        {
            "batch_id": b_rum,
            "domain": "rum_vitals",
            "generation": "1",
            "expected_rows": 4,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": ("raw/rum/1.gz",),
        },
    ]
    control.source_statuses_for_keys.side_effect = lambda _sid, doms, _keys: (
        {
            "raw/req/1.gz": "appended",
            "raw/req/miss.gz": "source_missing",
            "raw/req/2.gz": "appended",
        }
        if doms == ("request",)
        else {"raw/rum/1.gz": "appended"}
    )
    control.mark_publications_superseded.return_value = 2

    dup_calls: list[tuple[str, str, str, str]] = []
    dup_uuids = {
        publication_batch_uuid("svc-a", "request", "1", b_dup),
        publication_batch_uuid("svc-a", "request", "1", b_dup_missing_src),
    }

    def _dup_check(sid: str, dom: str, gen: str, uid: str) -> bool:
        dup_calls.append((sid, dom, gen, uid))
        if uid == publication_batch_uuid("svc-a", "request", "1", b_unmatched):
            raise RuntimeError("ch timeout")
        return uid in dup_uuids

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        duplicate_orphan_checker=_dup_check,
    )

    dry = reaper.reap("svc-a", apply=False, grace_seconds=300.0)
    assert set(dry.superseded) == {b_dup, b_dup_missing_src}
    assert dry.applied == 0
    assert dry.abandoned == ()
    assert dry.reconciled == ()
    assert dry.kept == {"clickhouse_rows_present": 2}
    control.mark_publications_superseded.assert_not_called()
    control.mark_publications_visible.assert_not_called()
    control.mark_publications_abandoned.assert_not_called()

    applied = reaper.reap("svc-a", apply=True, grace_seconds=300.0)
    assert set(applied.superseded) == {b_dup, b_dup_missing_src}
    assert applied.applied == 2
    assert applied.abandoned == ()
    assert applied.reconciled == ()
    assert applied.kept == {"clickhouse_rows_present": 2}
    control.mark_publications_superseded.assert_called_once_with("svc-a", tuple(sorted([b_dup, b_dup_missing_src])))
    control.mark_publications_visible.assert_not_called()
    control.mark_publications_abandoned.assert_not_called()
    assert all(dom == "request" for _, dom, _, _ in dup_calls)

    env_reaper = publication_reaper.reaper_from_environment(control, MagicMock())
    assert env_reaper is not None and env_reaper._duplicate_orphan_checker is not None


class _RepublishedOrphan:
    """A failed attempt over files a and b whose rows went out again as {a} and {b, c}, with ClickHouse receipts."""

    ACCEPTED = {"raw/a": 3, "raw/b": 4, "raw/c": 5}
    ATTEMPTS = {"orphan": ("raw/a", "raw/b"), "retry-1": ("raw/a",), "retry-2": ("raw/b", "raw/c")}
    DERIVED = ("assets_dims", "value_summary")

    def __init__(self, seed: _Seed) -> None:
        self.seed = seed
        self.receipts: dict[tuple[str, str, str], dict[str, object]] = {}
        self.receipt_lookups = 0
        for key, rows in self.ACCEPTED.items():
            self.sql(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, "
                "size_bytes, status, accepted_rows, discovered_at, updated_at) VALUES (%s, %s, 'request', %s, 'c', 1, "
                "'appended', %s, clock_timestamp() - interval '3 hours', clock_timestamp() - interval '1 hour')",
                (f"{seed.sid}:{key}", seed.sid, key, rows),
            )
        for attempt, keys in self.ATTEMPTS.items():
            accepted = sum(self.ACCEPTED[key] for key in keys)
            orphan = attempt == "orphan"
            # The reaper supersedes the request row after its sources settle, so that row is newer than all of them.
            self._publish(attempt, "request", "superseded" if orphan else "visible", 0.1 if orphan else 2, accepted)
            for domain in self.DERIVED:
                self._publish(attempt, domain, "pending" if orphan else "visible", 2.5 if orphan else 2, len(keys))

    def _publish(self, attempt: str, domain: str, status: str, age_hours: float, rows: int) -> None:
        batch_id = self.batch(attempt, domain)
        self.seed.publication(
            batch_id, domain, status=status, age_hours=age_hours, rows=rows, source_keys=self.ATTEMPTS[attempt]
        )
        visible = status == "visible"
        self.receipts[self.ref(attempt, domain)] = {
            "receipt_rows": 2 if visible else 1,
            "visible_receipt_rows": 1 if visible else 0,
            "latest_publication_state": "visible" if visible else "pending",
            "latest_expected_rows": rows,
            "latest_visible_rows": rows if visible else 0,
            "latest_quorum_acked": 1 if visible else 0,
        }

    def batch(self, attempt: str, domain: str) -> str:
        return publication_batch_id(f"{self.seed.sid}-{attempt}", "request", domain)

    def ref(self, attempt: str, domain: str) -> tuple[str, str, str]:
        return domain, "1", publication_batch_uuid(self.seed.sid, domain, "1", self.batch(attempt, domain))

    def sql(self, statement: str, params: tuple[object, ...]) -> None:
        with self.seed.control.transaction() as connection:
            connection.execute(statement, params)

    def set_publication(self, attempt: str, domain: str, assignment: str) -> None:
        self.sql(
            f"UPDATE high_scale_publication_manifests SET {assignment} WHERE batch_id=%s",
            (self.batch(attempt, domain),),
        )

    def drop_publication(self, attempt: str, domain: str) -> None:
        self.sql("DELETE FROM high_scale_publication_manifests WHERE batch_id=%s", (self.batch(attempt, domain),))

    def set_source(self, key: str, assignment: str) -> None:
        self.sql(
            f"UPDATE high_scale_source_objects SET {assignment} WHERE service_id=%s AND object_key=%s",
            (self.seed.sid, key),
        )

    def set_receipt(self, attempt: str, domain: str, **changes: object) -> None:
        self.receipts[self.ref(attempt, domain)].update(changes)

    def empty_the_orphans_sources(self) -> None:
        """No accepted rows in files a and b, with every replacement still complete because it also carries c."""
        for source in ("raw/a", "raw/b"):
            self.set_source(source, "accepted_rows=0")
        self.set_publication("orphan", "request", "expected_rows=0")
        for domain in ("request", *self.DERIVED):
            self.set_publication("retry-1", domain, 'source_keys_json=\'["raw/a", "raw/c"]\'')
        for attempt in ("retry-1", "retry-2"):
            self.set_publication(attempt, "request", "expected_rows=5, visible_rows=5")
            self.set_receipt(attempt, "request", latest_expected_rows=5, latest_visible_rows=5)

    def seed_archive_manifest(self, attempt: str) -> None:
        manifest_id = f"{self.seed.sid}-{attempt}"
        first_key = self.ATTEMPTS[attempt][0]
        self.sql(
            "INSERT INTO high_scale_archive_manifests ("
            "manifest_id, service_id, domain, source_key, source_checksum, source_size, "
            "artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
            "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
            "deletion_authorization_deadline, archive_epoch, owner_epoch, state"
            ") VALUES ("
            "%s, %s, 'request', %s, 'c', 1, "
            "'s3://archive/m.parquet', 'ac', 1, 1, 1, 'cd', "
            "'1', '1', clock_timestamp() - interval '3 hours', clock_timestamp() - interval '2 hours', "
            "clock_timestamp() + interval '1 day', clock_timestamp() + interval '2 days', 1, 1, 'manifest_committed'"
            ") ON CONFLICT (manifest_id) DO NOTHING",
            (manifest_id, self.seed.sid, first_key),
        )
        for key in self.ATTEMPTS[attempt]:
            self.sql(
                "INSERT INTO high_scale_archive_manifest_sources ("
                "manifest_id, source_key, source_checksum, source_size, row_start, row_count, deletion_deadline"
                ") VALUES (%s, %s, 'c', 1, 0, 1, clock_timestamp() + interval '2 days') "
                "ON CONFLICT (manifest_id, source_key) DO NOTHING",
                (manifest_id, key),
            )

    def drop_receipt(self, attempt: str, domain: str) -> None:
        del self.receipts[self.ref(attempt, domain)]

    def lookup(self, service_id: str, refs: frozenset[tuple[str, str, str]]) -> dict[tuple[str, str, str], object]:
        assert service_id == self.seed.sid
        self.receipt_lookups += 1
        return {ref: self.receipts[ref] for ref in refs if ref in self.receipts}

    def reaper(self, **overrides: object) -> PublicationReaper:
        options: dict[str, object] = {
            "control": self.seed.control,
            "visible_receipts": _no_receipts,
            "zero_rows_checker": lambda _s, _d, _u: False,
            "duplicate_orphan_checker": lambda _s, _d, _g, _u: False,
            "publication_receipts": self.lookup,
        }
        return PublicationReaper(**{**options, **overrides})  # type: ignore[arg-type]

    def statuses(self) -> dict[tuple[str, str], str]:
        with self.seed.control.transaction(read_only=True) as connection:
            by_batch = dict(
                connection.execute(
                    "SELECT batch_id, status FROM high_scale_publication_manifests WHERE service_id=%s",
                    (self.seed.sid,),
                ).fetchall()
            )
        names = {
            self.batch(attempt, domain): (attempt, domain)
            for attempt in self.ATTEMPTS
            for domain in ("request", *self.DERIVED)
        }
        return {names[batch_id]: status for batch_id, status in by_batch.items()}


def test_reaper_supersedes_derived_siblings_once_every_source_is_republished(seed) -> None:
    orphan = _RepublishedOrphan(seed)
    before = orphan.statuses()
    settled = tuple(sorted(orphan.batch("orphan", domain) for domain in orphan.DERIVED))

    dry = orphan.reaper().reap(seed.sid, apply=False, grace_seconds=300.0)
    assert (dry.superseded, dry.applied, dry.kept) == (settled, 0, {})
    assert orphan.statuses() == before
    assert orphan.receipt_lookups == 1

    applied = orphan.reaper().reap(seed.sid, apply=True, grace_seconds=300.0)
    assert (applied.superseded, applied.applied) == (settled, 2)
    assert applied.by_domain == {"assets_dims": 1, "value_summary": 1}
    assert applied.abandoned == () and applied.reconciled == ()
    assert orphan.statuses() == {**before, **{("orphan", domain): "superseded" for domain in orphan.DERIVED}}


def _raise(*_args: object) -> object:
    raise RuntimeError("lookup failed")


@pytest.mark.parametrize(
    "break_evidence",
    [
        pytest.param(
            lambda o: o.set_publication("retry-1", "value_summary", "status='superseded'"),
            id="replacement-superseded",
        ),
        pytest.param(
            lambda o: o.set_publication("retry-1", "value_summary", "status='pending'"), id="replacement-pending"
        ),
        pytest.param(
            lambda o: o.set_publication("retry-1", "value_summary", "status='abandoned'"), id="replacement-abandoned"
        ),
        pytest.param(
            lambda o: o.set_publication("retry-1", "value_summary", "expected_rows=2"), id="replacement-short"
        ),
        pytest.param(
            lambda o: (
                o.set_publication("retry-1", "value_summary", "expected_rows=0, visible_rows=0"),
                o.set_receipt("retry-1", "value_summary", latest_expected_rows=0, latest_visible_rows=0),
            ),
            id="replacement-empty",
        ),
        pytest.param(
            lambda o: (
                o.seed_archive_manifest("retry-1"),
                o.set_publication("retry-1", "value_summary", "source_keys_json=NULL"),
            ),
            id="replacement-without-sources",
        ),
        pytest.param(
            lambda o: o.set_publication(
                "retry-1", "value_summary", "updated_at=clock_timestamp() - interval '4 hours'"
            ),
            id="replacement-older-than-its-source",
        ),
        pytest.param(lambda o: o.drop_receipt("retry-1", "value_summary"), id="replacement-receipt-missing"),
        pytest.param(
            lambda o: o.set_receipt("retry-1", "value_summary", latest_publication_state="pending"),
            id="replacement-receipt-pending",
        ),
        pytest.param(
            lambda o: o.set_receipt("retry-1", "value_summary", latest_visible_rows=0),
            id="replacement-receipt-visible-rows",
        ),
        pytest.param(
            lambda o: o.set_receipt("retry-1", "value_summary", latest_expected_rows=2),
            id="replacement-receipt-expected-rows",
        ),
        pytest.param(
            lambda o: o.set_receipt("retry-1", "value_summary", latest_quorum_acked=0),
            id="replacement-receipt-no-quorum",
        ),
        pytest.param(lambda o: o.drop_publication("retry-1", "request"), id="replacement-request-missing"),
        pytest.param(
            lambda o: o.set_publication("retry-1", "request", "status='pending'"), id="replacement-request-pending"
        ),
        pytest.param(
            lambda o: o.set_publication("retry-1", "request", "visible_rows=2"), id="replacement-request-short"
        ),
        pytest.param(
            lambda o: o.set_publication("retry-1", "request", "generation='2'"),
            id="replacement-request-other-generation",
        ),
        pytest.param(
            lambda o: (
                o.seed_archive_manifest("retry-1"),
                o.set_publication(
                    "retry-1", "request", 'source_keys_json=\'["raw/a", "raw/c"]\', expected_rows=8, visible_rows=8'
                ),
                o.set_receipt("retry-1", "request", latest_expected_rows=8, latest_visible_rows=8),
            ),
            id="replacement-request-other-sources",
        ),
        pytest.param(lambda o: o.drop_receipt("retry-1", "request"), id="replacement-request-receipt-missing"),
        pytest.param(
            lambda o: o.set_receipt("retry-1", "request", latest_visible_rows=2),
            id="replacement-request-receipt-short",
        ),
        pytest.param(lambda o: o.set_source("raw/c", "accepted_rows=6"), id="replacement-does-not-match-ledger"),
        pytest.param(
            lambda o: o.sql("DELETE FROM high_scale_source_objects WHERE object_key=%s", ("raw/c",)),
            id="replacement-source-untracked",
        ),
        pytest.param(lambda o: o.set_publication("orphan", "request", "status='pending'"), id="own-request-pending"),
        pytest.param(
            lambda o: (
                o.set_publication("orphan", "request", "status='visible', visible_rows=7"),
                o.set_publication("orphan", "request", "updated_at=clock_timestamp() - interval '2 hours'"),
            ),
            id="own-request-visible",
        ),
        pytest.param(
            lambda o: o.set_publication("orphan", "request", "status='abandoned'"), id="own-request-abandoned"
        ),
        pytest.param(lambda o: o.drop_publication("orphan", "request"), id="own-request-missing"),
        pytest.param(
            lambda o: o.set_publication("orphan", "request", "expected_rows=6"), id="own-request-does-not-match-ledger"
        ),
        pytest.param(lambda o: o.empty_the_orphans_sources(), id="own-request-without-rows"),
        pytest.param(
            lambda o: o.set_publication("orphan", "request", "generation='2'"), id="own-request-other-generation"
        ),
        pytest.param(
            lambda o: o.set_publication("orphan", "request", "source_keys_json='[\"raw/a\"]', expected_rows=3"),
            id="own-request-other-sources",
        ),
        pytest.param(
            lambda o: o.set_publication("orphan", "value_summary", "source_keys_json=NULL"), id="own-sources-unknown"
        ),
        pytest.param(lambda o: o.drop_receipt("orphan", "value_summary"), id="own-receipt-missing"),
        pytest.param(
            lambda o: o.set_receipt("orphan", "value_summary", receipt_rows=2, visible_receipt_rows=1),
            id="own-receipt-was-visible",
        ),
        pytest.param(
            lambda o: o.set_receipt("orphan", "value_summary", latest_visible_rows=1), id="own-receipt-visible-rows"
        ),
        pytest.param(
            lambda o: o.set_receipt("orphan", "value_summary", latest_quorum_acked=1), id="own-receipt-quorum"
        ),
        pytest.param(
            lambda o: o.set_receipt("orphan", "value_summary", latest_expected_rows=9),
            id="own-receipt-expected-rows",
        ),
        pytest.param(
            lambda o: o.set_receipt("orphan", "value_summary", visible_receipt_rows=None), id="own-receipt-malformed"
        ),
        pytest.param(lambda o: o.set_source("raw/a", "status='source_missing'"), id="source-lost"),
        pytest.param(lambda o: o.set_source("raw/a", "status='claimed'"), id="source-still-claimed"),
    ],
)
def test_reaper_keeps_derived_sibling_pending_without_full_republish_evidence(seed, break_evidence) -> None:
    orphan = _RepublishedOrphan(seed)
    break_evidence(orphan)

    result = orphan.reaper().reap(seed.sid, apply=True, grace_seconds=300.0)

    assert orphan.batch("orphan", "value_summary") not in result.superseded
    assert orphan.statuses()[("orphan", "value_summary")] == "pending"
    assert sum(result.kept.values()) >= 1 and result.abandoned == ()


@pytest.mark.parametrize(
    "break_evidence",
    [
        pytest.param(
            lambda o: o.set_publication("retry-2", "value_summary", "status='abandoned'"),
            id="replacement-abandoned",
        ),
        pytest.param(
            lambda o: o.set_publication("orphan", "value_summary", "source_keys_json=NULL"), id="own-sources-unknown"
        ),
    ],
)
def test_reaper_judges_each_derived_domain_on_its_own_evidence(seed, break_evidence) -> None:
    orphan = _RepublishedOrphan(seed)
    break_evidence(orphan)

    result = orphan.reaper().reap(seed.sid, apply=True, grace_seconds=300.0)

    assert result.superseded == (orphan.batch("orphan", "assets_dims"),)
    assert result.kept == {"clickhouse_rows_present": 1}
    assert orphan.statuses()[("orphan", "value_summary")] == "pending"


@pytest.mark.parametrize("failing", ["publications_sharing_sources", "source_accepted_rows", "receipts"])
def test_reaper_keeps_derived_siblings_when_a_republish_lookup_fails(seed, monkeypatch, failing: str) -> None:
    orphan = _RepublishedOrphan(seed)
    overrides = {"publication_receipts": _raise} if failing == "receipts" else {}
    if failing != "receipts":
        monkeypatch.setattr(seed.control, failing, _raise)

    result = orphan.reaper(**overrides).reap(seed.sid, apply=True, grace_seconds=300.0)

    assert result.superseded == () and result.kept == {"clickhouse_rows_present": 2}
    assert {orphan.statuses()[("orphan", domain)] for domain in orphan.DERIVED} == {"pending"}


def test_reaper_never_settles_rum_publications_from_republished_siblings(seed, monkeypatch) -> None:
    for domain in ("rum_vitals", "rum_vitals_aggregate"):
        key = f"raw/{domain}"
        _seed_source_object(seed, key, domain="rum_vitals", status="appended", age_seconds=7200.0)
        seed.publication(f"{seed.sid}-{domain}", domain, status="pending", source_keys=(key,))
        seed.publication(f"{seed.sid}-{domain}-retry", domain, status="visible", source_keys=(key,))
    receipts = MagicMock()
    related = MagicMock(return_value=[])
    monkeypatch.setattr(seed.control, "publications_sharing_sources", related)
    reaper = PublicationReaper(
        control=seed.control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        publication_receipts=receipts,
    )

    result = reaper.reap(seed.sid, apply=True, grace_seconds=300.0)

    assert result.superseded == () and result.kept == {"clickhouse_rows_present": 2}
    related.assert_not_called()
    receipts.assert_not_called()


def test_publications_sharing_sources_reads_each_source_window_and_older_superseded_requests(seed) -> None:
    other = _Seed(seed.control, f"{seed.sid[:50]}-other")
    for key, discovered, updated in (("raw/old", 50, 49), ("raw/new", 3, 1), ("raw/new-2", 2.5, 1)):
        with seed.control.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_source_objects (object_id, service_id, domain, object_key, checksum, "
                "size_bytes, status, accepted_rows, discovered_at, updated_at) VALUES (%s, %s, 'request', %s, 'c', 1, "
                "'appended', 7, clock_timestamp() - make_interval(secs => %s), "
                "clock_timestamp() - make_interval(secs => %s))",
                (f"{seed.sid}:{key}", seed.sid, key, discovered * 3600, updated * 3600),
            )

    def publish(owner: _Seed, name: str, domain: str, status: str, age_hours: float, *keys: str) -> None:
        owner.publication(f"{seed.sid}-{name}", domain, status=status, age_hours=age_hours, rows=3, source_keys=keys)

    try:
        publish(seed, "old", "value_summary", "visible", 49.5, "raw/old")
        publish(seed, "both-windows", "value_summary", "visible", 2, "raw/new", "raw/new-2", "raw/unrelated")
        publish(seed, "twin", "request", "visible", 2, "raw/new")
        publish(seed, "superseded-later", "request", "superseded", 0.5, "raw/old", "raw/new")
        publish(seed, "between-windows", "value_summary", "visible", 20, "raw/new")
        publish(seed, "other-key", "value_summary", "visible", 2, "raw/unrelated")
        publish(seed, "other-domain", "assets_dims", "visible", 2, "raw/new")
        publish(seed, "superseded-derived", "value_summary", "superseded", 2, "raw/new")
        publish(seed, "pending", "value_summary", "pending", 2, "raw/new")
        publish(seed, "no-keys", "value_summary", "visible", 2)
        publish(other, "other-service", "value_summary", "visible", 2, "raw/new")
        publish(other, "other-service-superseded", "request", "superseded", 2, "raw/new")

        found = seed.control.publications_sharing_sources(
            seed.sid, ("request", "value_summary"), ("raw/old", "raw/new", "raw/new-2")
        )
    finally:
        other.cleanup()

    assert sorted(row["batch_id"].removeprefix(f"{seed.sid}-") for row in found) == [
        "both-windows",
        "old",
        "superseded-later",
        "twin",
    ]
    assert next(row for row in found if row["batch_id"].endswith("both-windows")) == {
        "batch_id": f"{seed.sid}-both-windows",
        "domain": "value_summary",
        "generation": "1",
        "status": "visible",
        "expected_rows": 3,
        "visible_rows": 3,
        "source_keys": ("raw/new", "raw/new-2", "raw/unrelated"),
    }
    assert seed.control.publications_sharing_sources(seed.sid, ("value_summary",), ()) == []
    assert seed.control.source_accepted_rows(seed.sid, ("request",), ("raw/old", "raw/gone")) == {"raw/old": 7}
    assert seed.control.source_accepted_rows(seed.sid, ("rum_vitals",), ("raw/old",)) == {}


def test_worker_and_cli_reapers_settle_derived_siblings_from_real_clickhouse_receipts(
    seed, monkeypatch: pytest.MonkeyPatch, capsys
) -> None:
    chdb = pytest.importorskip("chdb.session")
    orphan = _RepublishedOrphan(seed)
    session = chdb.Session()
    tables = (
        "high_scale_batch_publications",
        "request_facts",
        "request_facts_v2",
        "assets_minute_dims",
        "value_minute_summary",
    )
    try:
        for table in tables:
            session.query(f"DROP TABLE IF EXISTS {table}")
        _create_dup_orphan_chdb(session)
        ts = "2026-12-01 12:00:00.000"
        for domain in orphan.DERIVED:
            table = publication_reaper._PUBLICATION_CLICKHOUSE_TABLES[domain]
            session.query(
                f"CREATE TABLE {table} (service_id String, batch_id UUID) ENGINE = MergeTree ORDER BY service_id"
            )
            session.query(f"INSERT INTO {table} VALUES ('{seed.sid}', '{orphan.ref('orphan', domain)[2]}')")

        def insert_receipt(ref: tuple[str, str, str], sid: str, rows: int, state: str, version: int) -> None:
            visible = state == "visible"
            session.query(
                "INSERT INTO high_scale_batch_publications VALUES "
                f"('{ref[2]}', '{sid}', '{ref[0]}', '{ref[1]}', 'd', {rows}, {rows if visible else 0}, "
                f"{int(visible)}, '{state}', {version}, '{ts}')"
            )

        for ref, receipt in orphan.receipts.items():
            rows = int(str(receipt["latest_expected_rows"]))
            insert_receipt(ref, seed.sid, rows, "pending", 1)
            if receipt["latest_publication_state"] == "visible":
                insert_receipt(ref, seed.sid, rows, "visible", 2)
        client = _ChdbParamClient(session)
        client.close = lambda: None  # type: ignore[attr-defined]

        def from_environment(factory):
            check = factory(client)
            check._clickhouse_client = client
            return lambda: check

        monkeypatch.setattr(
            publication_reaper,
            "_visible_receipts_from_environment",
            from_environment(publication_reaper.clickhouse_visible_receipts),
        )
        monkeypatch.setattr(
            publication_reaper,
            "_zero_rows_checker_from_environment",
            from_environment(publication_reaper.clickhouse_batch_has_no_rows),
        )
        assert publication_reaper.main(["--service-id", seed.sid, "--grace-seconds", "300"]) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["applied"] == 0 and report["kept"] == {}
        assert orphan.statuses()[("orphan", "value_summary")] == "pending"

        env_reaper = publication_reaper.reaper_from_environment(seed.control, client)
        assert env_reaper is not None
        result = env_reaper.maybe_reap(seed.sid)
        assert result is not None and result.by_domain == {"assets_dims": 1, "value_summary": 1}
        assert orphan.statuses()[("orphan", "value_summary")] == "superseded"
        for domain in orphan.DERIVED:
            table = publication_reaper._PUBLICATION_CLICKHOUSE_TABLES[domain]
            assert client.execute(f"SELECT count() AS n FROM {table}") == [{"n": 1}]

        # Receipts that share the batch id but not the service, domain or generation must not count as evidence.
        own = orphan.ref("orphan", "value_summary")
        insert_receipt(own, "another-service", 2, "visible", 3)
        insert_receipt(("cmcd", own[1], own[2]), seed.sid, 2, "visible", 3)
        insert_receipt((own[0], "2", own[2]), seed.sid, 2, "visible", 3)
        absent = ("value_summary", "1", "00000000-0000-0000-0000-000000000099")
        lookup = publication_reaper.clickhouse_publication_receipts(client)
        found = lookup(seed.sid, frozenset({own, orphan.ref("retry-1", "value_summary"), absent}))

        def without_version_count(receipt):  # ClickHouse may merge a receipt's older versions away.
            return {k: v for k, v in receipt.items() if k.startswith(("latest_", "visible_receipt"))}

        assert {ref: without_version_count(row) for ref, row in found.items()} == {
            ref: without_version_count(orphan.receipts[ref]) for ref in (own, orphan.ref("retry-1", "value_summary"))
        }
    finally:
        for table in tables:
            session.query(f"DROP TABLE IF EXISTS {table}")
        session.close()


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_large_indexed_timeout_and_exponential_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace
    from uuid import UUID

    from backend.core.clickhouse.constants import ClickHouseError

    large_bids = {str(UUID(int=i + 1)) for i in range(30)}
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    now = 100.0
    monkeypatch.setattr(publication_reaper.time, "monotonic", lambda: now)
    seen_settings: list[object] = []
    seen_chunk_sizes: list[int] = []

    class _IndexedTimeoutClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict | None = None, *, settings=None):
            if "system.data_skipping_indices" in sql:
                return [{"table": "request_facts"}]
            seen_settings.append(settings)
            raw_ids = (params or {}).get("batch_ids", "")
            seen_chunk_sizes.append(len([tok for tok in raw_ids.strip("[]").split(",") if tok]))
            raise ClickHouseError("timeout", query_id="qid-bloom", status_code=500, ch_code=159)

    checker = publication_reaper.clickhouse_batch_has_no_rows(_IndexedTimeoutClient())
    # Chunking caps indexed probes at 4 UUIDs (low bloom false-positive rate, no 120s timeout needed), and timeouts back off 600s -> 1200s -> 2400s.
    with pytest.raises(ClickHouseError):
        checker.batch("svc-exp", {"request": large_bids})  # type: ignore[attr-defined]
    assert seen_settings == [None]
    assert seen_chunk_sizes == [4]
    now = 699.0
    assert checker.batch("svc-exp", {"request": large_bids}) == frozenset()  # type: ignore[attr-defined]
    assert len(seen_settings) == 1
    # Timeout #2: doubles to 1200s backoff.
    now = 701.0
    with pytest.raises(ClickHouseError):
        checker.batch("svc-exp", {"request": large_bids})  # type: ignore[attr-defined]
    assert len(seen_settings) == 2
    now = 1900.0
    assert checker.batch("svc-exp", {"request": large_bids}) == frozenset()  # type: ignore[attr-defined]
    assert len(seen_settings) == 2
    # Timeout #3: doubles to 2400s backoff.
    now = 1902.0
    with pytest.raises(ClickHouseError):
        checker.batch("svc-exp", {"request": large_bids})  # type: ignore[attr-defined]
    assert len(seen_settings) == 3
    now = 4301.0
    assert checker.batch("svc-exp", {"request": large_bids}) == frozenset()  # type: ignore[attr-defined]
    assert len(seen_settings) == 3


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_chunks_and_rotates_bounded_sweeps(monkeypatch: pytest.MonkeyPatch) -> None:
    import json
    from uuid import UUID

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    ordered_bids = [str(UUID(int=100 + i + 1)) for i in range(65)]
    seen_chunks: list[list[str]] = []

    class _RecordingClient:
        def execute(self, sql: str, params: dict | None = None):
            assert "PREWHERE service_id={service_id:String} AND batch_id IN {batch_ids:Array(UUID)}" in sql
            assert params is not None and params["service_id"] == "svc-rot"
            assert not any(bid in sql for bid in ordered_bids)
            chunk = json.loads(params["batch_ids"].replace("'", '"'))
            assert len(chunk) <= 4
            seen_chunks.append(chunk)
            return []

    checker = publication_reaper.clickhouse_batch_has_no_rows(_RecordingClient())
    with pytest.raises(ValueError, match="max_chunks must be positive"):
        checker.batch("svc-rot", {"request": set(ordered_bids)}, max_chunks=0)  # type: ignore[attr-defined]

    # Sweep 1 checks only 2 chunks (8 UUIDs); unchecked tail 57 are never reported empty.
    empty_1 = checker.batch("svc-rot", {"request": set(ordered_bids)}, max_chunks=2)  # type: ignore[attr-defined]
    assert [len(c) for c in seen_chunks] == [4, 4]
    assert empty_1 == frozenset(ordered_bids[:8])

    # Even after the first 8 disappear and 3 smaller UUIDs arrive, cursor continues at the remaining tail 57.
    new_head = [str(UUID(int=1 + i)) for i in range(3)]
    seen_chunks.clear()
    empty_2 = checker.batch(  # type: ignore[attr-defined]
        "svc-rot", {"request": set(new_head + ordered_bids[8:])}, max_chunks=2
    )
    assert [len(c) for c in seen_chunks] == [4, 4]
    assert seen_chunks == [ordered_bids[8:12], ordered_bids[12:16]]
    assert empty_2 == frozenset(ordered_bids[8:16])

    # Drain remaining chunks so cursor wraps cleanly back to the new head.
    for _ in range(10):
        seen_chunks.clear()
        checker.batch("svc-rot", {"request": set(new_head + ordered_bids[8:])}, max_chunks=2)  # type: ignore[attr-defined]
        if seen_chunks and seen_chunks[0][0] == new_head[0]:
            break
    assert seen_chunks[0][: len(new_head)] == new_head

    # Without max_chunks, every passed batch is checked in chunks of <= 4.
    seen_chunks.clear()
    empty_all = checker.batch("svc-rot", {"request": set(ordered_bids)})  # type: ignore[attr-defined]
    assert [len(c) for c in seen_chunks] == [4] * 16 + [1]
    assert empty_all == frozenset(ordered_bids)


@pytest.mark.no_postgres
def test_reaper_zero_rows_for_batches_passes_max_chunks_only_without_abandon() -> None:
    from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid

    seen_budgets: list[int | None] = []
    b_ids = [f"b-{i}" for i in range(60)]
    u_map = {b: publication_batch_uuid("svc-b", "request", "1", b) for b in b_ids}

    def _checker(service_id: str, domain: str, batch_uuid: str) -> bool:  # noqa: ARG001
        return False

    def _batch(service_id: str, by_domain: dict[str, set[str]], *, max_chunks: int | None = None) -> frozenset[str]:  # noqa: ARG001
        seen_budgets.append(max_chunks)
        ordered = sorted(by_domain["request"])
        return frozenset(ordered[:50] if max_chunks == 2 else ordered)

    _batch._supports_max_chunks = True  # type: ignore[attr-defined]
    _checker.batch = _batch  # type: ignore[attr-defined]

    reaper = PublicationReaper(control=MagicMock(), visible_receipts=_no_receipts, zero_rows_checker=_checker)
    candidates = [(b, "request", "1") for b in b_ids]
    res_budgeted, checked_budgeted = reaper._zero_rows_for_batches("svc-b", candidates)
    assert seen_budgets == [2]
    assert len(res_budgeted) == 50
    assert res_budgeted == {b for b, u in u_map.items() if u in sorted(u_map.values())[:50]}
    assert checked_budgeted == set(b_ids)

    res_full, checked_full = reaper._zero_rows_for_batches("svc-b", candidates, max_chunks=None)
    assert seen_budgets == [2, None]
    assert res_full == set(b_ids)
    assert checked_full == set(b_ids)


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_request_aggregates_chdb_predicate_safety(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    from uuid import UUID

    chdb = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "1")
    monkeypatch.delenv("HIGH_SCALE_AGG_V1_WRITE", raising=False)

    b_status, b_cache_only, b_other_svc, b_empty, b_v1_cache_only = (str(UUID(int=i)) for i in range(1, 6))
    session = chdb.Session()
    try:
        for table in ("request_aggregates", "request_aggregates_v2"):
            session.query(f"DROP TABLE IF EXISTS {table}")
        session.query(
            "CREATE TABLE request_aggregates ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), dimension LowCardinality(String), "
            "value String, request_count UInt64, batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), w_request_count Float64 DEFAULT 0"
            ") ENGINE = MergeTree() ORDER BY (service_id, bucket_start, dimension, value, batch_id)"
        )
        session.query(
            "CREATE TABLE request_aggregates_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), dimension LowCardinality(String), "
            "value String, request_count UInt64, batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), w_request_count Float64 DEFAULT 0, "
            "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1"
            ") ENGINE = MergeTree() ORDER BY (service_id, dimension, bucket_start, value, batch_id)"
        )
        ts = "2026-12-01 12:00:00"
        session.query(
            "INSERT INTO request_aggregates VALUES "
            f"('svc-a', '{ts}', 'status', '200', 5, '{b_status}', 'pending', 5.0), "
            f"('svc-a', '{ts}', 'cache', 'HIT', 3, '{b_v1_cache_only}', 'pending', 3.0), "
            f"('svc-other', '{ts}', 'status', '200', 9, '{b_other_svc}', 'pending', 9.0)"
        )
        session.query(
            "INSERT INTO request_aggregates_v2 VALUES "
            f"('svc-a', '{ts}', 'status', '200', 5, '{b_status}', 'pending', 5.0), "
            f"('svc-a', '{ts}', 'cache', 'MISS', 2, '{b_cache_only}', 'pending', 2.0), "
            f"('svc-other', '{ts}', 'status', '200', 9, '{b_other_svc}', 'pending', 9.0)"
        )

        queries: list[tuple[str, dict]] = []

        class _ChdbClient:
            def execute(self, sql: str, params: dict | None = None):
                assert params is not None
                queries.append((sql, dict(params)))
                rendered = sql.replace("{service_id:String}", "'" + params["service_id"] + "'").replace(
                    "{batch_ids:Array(UUID)}", params["batch_ids"]
                )
                raw = session.query(rendered, "JSON")
                return json.loads(raw.bytes())["data"]

        checker = publication_reaper.clickhouse_batch_has_no_rows(_ChdbClient())
        all_bids = {b_status, b_cache_only, b_other_svc, b_empty, b_v1_cache_only}
        empty = checker.batch("svc-a", {"request_aggregate": all_bids})  # type: ignore[attr-defined]
        assert empty == frozenset({b_other_svc, b_empty})
        assert len(queries) == 4
        assert "`request_aggregates_v2`" in queries[0][0]
        assert "`request_aggregates`" in queries[1][0]
        assert "`request_aggregates_v2`" in queries[2][0]
        assert "`request_aggregates`" in queries[3][0]
        for sql, params in queries:
            assert (
                "PREWHERE service_id={service_id:String} AND dimension IN ('cache', 'status') "
                "AND batch_id IN {batch_ids:Array(UUID)}"
            ) in sql
            assert not any(bid in sql for bid in all_bids)
            assert params["service_id"] == "svc-a"

        # Verify real ClickHouseClient.execute preserves param_batch_ids verbatim over multipart encoding.
        from email.parser import BytesParser
        from email.policy import default as email_default

        import httpx

        from backend.config import ClickHouseConfig
        from backend.core.clickhouse import ClickHouseClient

        wire_forms: list[dict[str, list[str]]] = []

        def _transport(request: httpx.Request) -> httpx.Response:
            message = BytesParser(policy=email_default).parsebytes(
                b"Content-Type: " + request.headers["content-type"].encode() + b"\r\n\r\n" + request.content
            )
            form = {
                part.get_param("name", header="content-disposition"): [part.get_payload(decode=True).decode()]
                for part in message.iter_parts()
            }
            wire_forms.append(form)
            sql_text = form["query"][0]
            if "system.data_skipping_indices" in sql_text:
                return httpx.Response(200, json={"data": [{"table": "request_aggregates_v2"}]})
            rendered = sql_text.replace("{service_id:String}", "'" + form["param_service_id"][0] + "'").replace(
                "{batch_ids:Array(UUID)}", form["param_batch_ids"][0]
            )
            raw = session.query(rendered, "JSON")
            data = json.loads(raw.bytes())["data"]
            return httpx.Response(200, json={"data": data})

        real_ch = ClickHouseClient(
            ClickHouseConfig(
                host="localhost",
                port=8123,
                database="default",
                user="default",
                password="",
                secure=False,
                pool_max_size=1,
                pool_timeout_s=0.05,
            ),
            transport=httpx.MockTransport(_transport),
        )
        try:
            real_checker = publication_reaper.clickhouse_batch_has_no_rows(real_ch)
            assert real_checker.batch("svc-a", {"request_aggregate": all_bids}) == frozenset({b_other_svc, b_empty})  # type: ignore[attr-defined]
        finally:
            real_ch.close()
        agg_forms = [f for f in wire_forms if "system.data_skipping_indices" not in f["query"][0]]
        assert len(agg_forms) == 4
        assert all(not any(bid in f["query"][0] for bid in all_bids) for f in agg_forms)
        assert all("param_batch_ids" in f and f["param_service_id"] == ["svc-a"] for f in agg_forms)
    finally:
        session.close()


@pytest.mark.no_postgres
def test_reaper_zero_rows_for_batches_isolates_domain_timeouts() -> None:
    from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid

    req_uuid = publication_batch_uuid("svc-iso", "request", "1", "b-req")
    cmcd_uuid = publication_batch_uuid("svc-iso", "cmcd", "1", "b-cmcd")

    def _checker(service_id: str, domain: str, batch_uuid: str) -> bool:  # noqa: ARG001
        return False

    def _batch(service_id: str, by_domain: dict[str, set[str]]) -> frozenset[str]:  # noqa: ARG001
        if "request" in by_domain:
            raise RuntimeError("request_facts timed out")
        return frozenset({cmcd_uuid})

    _checker.batch = _batch  # type: ignore[attr-defined]
    reaper = PublicationReaper(control=MagicMock(), visible_receipts=_no_receipts, zero_rows_checker=_checker)
    empty, checked = reaper._zero_rows_for_batches(
        "svc-iso",
        [("b-req", "request", "1"), ("b-cmcd", "cmcd", "1")],
    )
    assert req_uuid != cmcd_uuid
    assert empty == {"b-cmcd"}
    assert checked == {"b-cmcd"}


class _ChdbPromoterClient(_ChdbParamClient):
    """chdb test client that also supports insert_rows on high_scale_batch_publications."""

    def __init__(self, session) -> None:
        super().__init__(session)
        self.inserts: list[tuple[str, list[str], list[tuple]]] = []

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> int:
        self.inserts.append((table, list(columns), list(rows)))
        values_sql = []
        for row in rows:
            parts = []
            for val in row:
                if hasattr(val, "strftime"):
                    ts = val.strftime("%Y-%m-%d %H:%M:%S.") + f"{val.microsecond // 1000:03d}"
                    parts.append(f"'{ts}'")
                elif isinstance(val, bool):
                    parts.append("1" if val else "0")
                elif isinstance(val, int):
                    parts.append(str(val))
                else:
                    escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
                    parts.append(f"'{escaped}'")
            values_sql.append("(" + ", ".join(parts) + ")")
        col_sql = ", ".join(f"`{col}`" for col in columns)
        self._session.query(f"INSERT INTO `{table}` ({col_sql}) VALUES " + ", ".join(values_sql))
        return len(rows)


def _create_receipt_table_chdb(session) -> None:
    session.query(
        "CREATE TABLE high_scale_batch_publications ("
        "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
        "generation String, batch_digest String, expected_rows UInt64, visible_rows UInt64, "
        "quorum_acked UInt8, publication_state Enum8('pending' = 1, 'visible' = 2), "
        "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
        ") ENGINE = ReplacingMergeTree(manifest_version) "
        "ORDER BY (service_id, domain, generation, batch_id)"
    )


def _create_derived_chdb_table(session, table: str) -> None:
    session.query(
        f"CREATE TABLE `{table}` ("
        "service_id LowCardinality(String), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2)"
        ") ENGINE = MergeTree ORDER BY (service_id, batch_id)"
    )


@pytest.mark.no_postgres
def test_derived_batch_promoter_chdb_promotes_four_live_domains_and_is_idempotent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime

    chdb = pytest.importorskip("chdb.session")
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", raising=False)
    sid = "svc-promote-demo"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    cases = [
        ("b-origin", "origin_summary", "origin_minute_summary", 1, "sha256:origin", 1),
        ("b-perf-sum", "performance_summary", "performance_minute_summary", 1, "sha256:perf-sum", 1),
        ("b-net-dim", "network_dimensions", "network_minute_dimensions", 18, "sha256:net-dim", 1),
        ("b-scatter", "performance_scatter", "performance_scatter_samples", 1, "sha256:scatter", 2),
    ]
    tables = ("high_scale_batch_publications", *(t for _, _, t, _, _, _ in cases))
    session = chdb.Session()
    try:
        for table in tables:
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        _create_receipt_table_chdb(session)
        ts = "2026-12-29 10:00:00.000"
        pg_manifests: dict[str, BatchManifest] = {}
        pending_rows: list[dict[str, object]] = []
        for batch_id, domain, table, expected, digest, init_ver in cases:
            _create_derived_chdb_table(session, table)
            uid = publication_batch_uuid(sid, domain, "7", batch_id)
            for ver in range(1, init_ver + 1):
                session.query(
                    "INSERT INTO high_scale_batch_publications VALUES "
                    f"('{uid}', '{sid}', '{domain}', '7', '{digest}', {expected}, 0, 0, 'pending', {ver}, '{ts}')"
                )
            values = ", ".join(f"('{sid}', '{uid}', 'visible')" for _ in range(expected))
            session.query(f"INSERT INTO `{table}` VALUES {values}")
            source_keys = (f"raw/{batch_id}.gz",)
            pg_manifests[batch_id] = BatchManifest(
                batch_id, sid, domain, "7", digest, expected, PublicationStatus.PENDING, source_keys=source_keys
            )
            pending_rows.append(
                {
                    "batch_id": batch_id,
                    "domain": domain,
                    "generation": "7",
                    "expected_rows": expected,
                    "age_seconds": 10 * 86400.0,
                    "updated_at": now,
                    "source_keys": source_keys,
                }
            )

        events: list[str] = []
        client = _ChdbPromoterClient(session)
        orig_insert = client.insert_rows

        def _tracked_insert(table: str, columns: list[str], rows: list[tuple]) -> int:
            events.append(f"ch_insert:{table}:{rows[0][2]}:v{rows[0][9]}")
            return orig_insert(table, columns, rows)

        client.insert_rows = _tracked_insert  # type: ignore[method-assign]

        control = MagicMock()
        control.pending_publication_domains.return_value = tuple(sorted(d for _, d, _, _, _, _ in cases))
        control.committed_archive_manifests.return_value = []
        control.publication_manifest_states.return_value = {}
        control.archive_manifest_domains_for_service.return_value = []
        control.archive_manifest_source_states.return_value = {}
        control.archive_manifest_domains.return_value = {}
        control.pending_publication_manifests.return_value = pending_rows
        control.source_statuses_for_keys.return_value = {f"raw/{b}.gz": "appended" for b, *_ in cases}
        control.publications_sharing_sources.return_value = []
        control.get_batch_manifest.side_effect = lambda bid: pg_manifests.get(bid)

        def _mark_visible(service_id: str, rows_by_batch: dict[str, int]) -> int:
            assert service_id == sid
            events.append(f"pg_visible:{','.join(sorted(rows_by_batch))}")
            updated = 0
            for bid, vis_rows in rows_by_batch.items():
                cur = pg_manifests[bid]
                if cur.status is PublicationStatus.PENDING:
                    pg_manifests[bid] = BatchManifest(
                        cur.batch_id,
                        cur.service_id,
                        cur.domain,
                        cur.generation,
                        cur.digest,
                        cur.expected_rows,
                        PublicationStatus.VISIBLE,
                        visible_rows=vis_rows,
                        source_keys=cur.source_keys,
                    )
                    updated += 1
            return updated

        control.mark_publications_visible.side_effect = _mark_visible

        promoter = publication_reaper.clickhouse_derived_batch_promoter(client)
        reaper = PublicationReaper(
            control=control,
            visible_receipts=clickhouse_visible_receipts(client),
            zero_rows_checker=publication_reaper.clickhouse_batch_has_no_rows(client),
            publication_receipts=publication_reaper.clickhouse_publication_receipts(client),
            batch_promoter=promoter,
        )

        # Dry run reports would_promote without mutating CH or PG, and does not flag them for abandon.
        dry = reaper.reap(sid, apply=False, grace_seconds=300.0, abandon_after_seconds=86400.0)
        assert dry.promoted == tuple(sorted(b for b, *_ in cases))
        assert dry.promoted_applied == 0
        assert dry.promoted_by_domain == {d: 1 for _, d, _, _, _, _ in cases}
        assert dry.abandoned == ()
        assert dry.kept == {}
        assert events == []
        assert client.inserts == []
        assert all(m.status is PublicationStatus.PENDING for m in pg_manifests.values())

        # Live apply inserts CH visible receipts strictly before flipping PG to visible.
        applied = reaper.reap(sid, apply=True, grace_seconds=300.0, abandon_after_seconds=86400.0)
        assert applied.promoted == tuple(sorted(b for b, *_ in cases))
        assert applied.promoted_applied == 4
        assert applied.abandoned == ()
        assert applied.kept == {}
        assert events[-1].startswith("pg_visible:")
        assert all(ev.startswith("ch_insert:high_scale_batch_publications:") for ev in events[:-1])
        assert sorted(events[:-1]) == sorted(
            f"ch_insert:high_scale_batch_publications:{domain}:v{init_ver + 1}"
            for _, domain, _, _, _, init_ver in cases
        )
        # Verify receipt contents and untouched data tables.
        for batch_id, domain, table, expected, digest, init_ver in cases:
            uid = publication_batch_uuid(sid, domain, "7", batch_id)
            rcpt = client.execute(
                "SELECT argMax(publication_state, manifest_version) AS state, "
                "argMax(visible_rows, manifest_version) AS vis, "
                "argMax(quorum_acked, manifest_version) AS ack, "
                "argMax(batch_digest, manifest_version) AS dig, "
                "argMax(generation, manifest_version) AS gen, "
                "max(manifest_version) AS ver "
                "FROM high_scale_batch_publications "
                f"WHERE service_id='{sid}' AND domain='{domain}' AND batch_id='{uid}'"
            )
            assert rcpt == [
                {
                    "state": "visible",
                    "vis": expected,
                    "ack": 1,
                    "dig": digest,
                    "gen": "7",
                    "ver": init_ver + 1,
                }
            ]
            assert client.execute(f"SELECT count() AS n FROM `{table}`") == [{"n": expected}]
            assert pg_manifests[batch_id].status is PublicationStatus.VISIBLE
            assert pg_manifests[batch_id].visible_rows == expected

        # Simulate a concurrent sweep that had already read manifest_version=1 before the first write landed.
        b_orig, dom_orig, _, exp_orig, dig_orig, ver_orig = cases[0]
        uid_orig = publication_batch_uuid(sid, dom_orig, "7", b_orig)
        stale_candidate = publication_reaper.PromotionCandidate(ver_orig, dig_orig, exp_orig)
        promoter.promote(sid, dom_orig, "7", uid_orig, stale_candidate)
        final_rcpt = client.execute(
            "SELECT argMax(publication_state, manifest_version) AS state, "
            "argMax(visible_rows, manifest_version) AS vis, "
            "argMax(quorum_acked, manifest_version) AS ack, "
            "max(manifest_version) AS ver "
            "FROM high_scale_batch_publications "
            f"WHERE service_id='{sid}' AND domain='{dom_orig}' AND batch_id='{uid_orig}'"
        )
        assert final_rcpt == [{"state": "visible", "vis": exp_orig, "ack": 1, "ver": ver_orig + 1}]

        # A subsequent sweep sees the batches via clickhouse_visible_receipts (reconcile path), not re-promote.
        pg_manifests["b-origin"] = BatchManifest(
            "b-origin",
            sid,
            "origin_summary",
            "7",
            "sha256:origin",
            1,
            PublicationStatus.PENDING,
            source_keys=("raw/b-origin.gz",),
        )
        control.pending_publication_manifests.return_value = [pending_rows[0]]
        control.pending_publication_domains.return_value = ("origin_summary",)
        inserts_before = len(client.inserts)
        followup = reaper.reap(sid, apply=True, grace_seconds=300.0)
        assert followup.reconciled == ("b-origin",)
        assert followup.promoted == ()
        assert len(client.inserts) == inserts_before
        assert pg_manifests["b-origin"].status is PublicationStatus.VISIBLE
    finally:
        for table in tables:
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        session.close()


@pytest.mark.no_postgres
def test_derived_batch_promoter_chdb_fail_closed_invariants(monkeypatch: pytest.MonkeyPatch) -> None:
    chdb = pytest.importorskip("chdb.session")
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    sid = "svc-fail-closed"
    ts = "2026-12-29 10:00:00.000"
    session = chdb.Session()
    try:
        for table in ("high_scale_batch_publications", "origin_minute_summary"):
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        _create_receipt_table_chdb(session)
        _create_derived_chdb_table(session, "origin_minute_summary")

        def _uid(name: str) -> str:
            return publication_batch_uuid(sid, "origin_summary", "1", name)

        # Valid baseline (also used to prove fact domains and invalid UUIDs are rejected).
        uid_ok = _uid("ok")
        uid_no_rcpt = _uid("no-rcpt")
        uid_already_vis = _uid("already-vis")
        uid_ever_vis = _uid("ever-vis")
        uid_vis_rows = _uid("vis-rows")
        uid_quorum = _uid("quorum")
        uid_ver0 = _uid("ver0")
        uid_exp0 = _uid("exp0")
        uid_exp_mismatch = _uid("exp-mismatch")
        uid_digest_conflict = _uid("digest-conflict")
        uid_digest_empty = _uid("digest-empty")
        uid_exp_conflict = _uid("exp-conflict")
        uid_data_empty = _uid("data-empty")
        uid_data_short = _uid("data-short")
        uid_data_dup = _uid("data-dup")
        uid_data_pending = _uid("data-pending")

        receipt_inserts = [
            f"('{uid_ok}', '{sid}', 'origin_summary', '1', 'd-ok', 2, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_already_vis}', '{sid}', 'origin_summary', '1', 'd-1', 2, 2, 1, 'visible', 1, '{ts}')",
            f"('{uid_ever_vis}', '{sid}', 'origin_summary', '1', 'd-1', 2, 2, 1, 'visible', 1, '{ts}')",
            f"('{uid_vis_rows}', '{sid}', 'origin_summary', '1', 'd-1', 2, 1, 0, 'pending', 1, '{ts}')",
            f"('{uid_quorum}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 1, 'pending', 1, '{ts}')",
            f"('{uid_ver0}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 0, '{ts}')",
            f"('{uid_exp0}', '{sid}', 'origin_summary', '1', 'd-1', 0, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_exp_mismatch}', '{sid}', 'origin_summary', '1', 'd-1', 3, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_digest_conflict}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_digest_empty}', '{sid}', 'origin_summary', '1', '', 2, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_exp_conflict}', '{sid}', 'origin_summary', '1', 'd-1', 1, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_data_empty}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_data_short}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_data_dup}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 1, '{ts}')",
            f"('{uid_data_pending}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 1, '{ts}')",
        ]
        session.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(receipt_inserts))
        # Second unmerged part for multi-version conflict/ever-visible tests.
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{uid_ever_vis}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 2, '{ts}'), "
            f"('{uid_digest_conflict}', '{sid}', 'origin_summary', '1', 'd-2', 2, 0, 0, 'pending', 2, '{ts}'), "
            f"('{uid_exp_conflict}', '{sid}', 'origin_summary', '1', 'd-1', 2, 0, 0, 'pending', 2, '{ts}')"
        )
        data_rows: list[str] = []
        for uid in (
            uid_ok,
            uid_no_rcpt,
            uid_already_vis,
            uid_ever_vis,
            uid_vis_rows,
            uid_quorum,
            uid_ver0,
            uid_exp_mismatch,
            uid_digest_conflict,
            uid_digest_empty,
            uid_exp_conflict,
        ):
            data_rows.extend([f"('{sid}', '{uid}', 'visible')", f"('{sid}', '{uid}', 'visible')"])
        data_rows.append(f"('{sid}', '{uid_data_short}', 'visible')")
        data_rows.extend([f"('{sid}', '{uid_data_dup}', 'visible')"] * 3)
        data_rows.extend([f"('{sid}', '{uid_data_pending}', 'visible')", f"('{sid}', '{uid_data_pending}', 'pending')"])
        session.query("INSERT INTO origin_minute_summary VALUES " + ", ".join(data_rows))

        client = _ChdbPromoterClient(session)
        promoter = publication_reaper.clickhouse_derived_batch_promoter(client)
        assert promoter.check(sid, "origin_summary", "1", uid_ok, 2) == publication_reaper.PromotionCandidate(
            manifest_version=1, batch_digest="d-ok", expected_rows=2
        )
        assert promoter.check(sid, "origin_summary", "1", uid_exp0, 0) is None
        for bad_uid in (
            uid_no_rcpt,
            uid_already_vis,
            uid_ever_vis,
            uid_vis_rows,
            uid_quorum,
            uid_ver0,
            uid_exp_mismatch,
            uid_digest_conflict,
            uid_digest_empty,
            uid_exp_conflict,
            uid_data_empty,
            uid_data_short,
            uid_data_dup,
            uid_data_pending,
        ):
            assert promoter.check(sid, "origin_summary", "1", bad_uid, 2) is None, bad_uid

        # Wrong generation fails closed.
        assert promoter.check(sid, "origin_summary", "2", uid_ok, 2) is None
        # Non-derived fact domains are refused without querying ClickHouse.
        spy = MagicMock()
        spy_promoter = publication_reaper.clickhouse_derived_batch_promoter(spy)
        for fact_domain in ("request", "cmcd", "rum_vitals", "rum_errors"):
            assert spy_promoter.check(sid, fact_domain, "1", uid_ok, 2) is None
            with pytest.raises(ValueError, match="Invalid derived batch promotion candidate"):
                spy_promoter.promote(
                    sid,
                    fact_domain,
                    "1",
                    uid_ok,
                    publication_reaper.PromotionCandidate(1, "d-ok", 2),
                )
        spy.execute.assert_not_called()
        spy.insert_rows.assert_not_called()
        # Invalid UUID rejected.
        with pytest.raises(ValueError):
            promoter.check(sid, "origin_summary", "1", "x') OR 1=1 --", 2)
    finally:
        for table in ("high_scale_batch_publications", "origin_minute_summary"):
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        session.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("domain", "env_var", "v1_table", "v2_table"),
    [
        ("request_aggregate", "HIGH_SCALE_AGG_V2_DUAL_WRITE", "request_aggregates", "request_aggregates_v2"),
        (
            "performance_dimensions",
            "HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE",
            "performance_minute_dimensions",
            "performance_minute_dimensions_v2",
        ),
    ],
)
def test_derived_batch_promoter_chdb_dual_write_requires_both_v1_and_v2(
    monkeypatch: pytest.MonkeyPatch,
    domain: str,
    env_var: str,
    v1_table: str,
    v2_table: str,
) -> None:
    chdb = pytest.importorskip("chdb.session")
    monkeypatch.setenv(env_var, "1")
    sid = "svc-dual"
    ts = "2026-12-29 10:00:00.000"
    session = chdb.Session()
    try:
        for table in ("high_scale_batch_publications", v1_table, v2_table):
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        _create_receipt_table_chdb(session)
        _create_derived_chdb_table(session, v1_table)
        _create_derived_chdb_table(session, v2_table)

        def _uid(name: str) -> str:
            return publication_batch_uuid(sid, domain, "1", name)

        cases = {
            "both_ok": (["visible", "visible"], ["visible", "visible"], True),
            "v2_empty": (["visible", "visible"], [], False),
            "v2_short": (["visible", "visible"], ["visible"], False),
            "v2_dup": (["visible", "visible"], ["visible", "visible", "visible"], False),
            "v2_pending": (["visible", "visible"], ["visible", "pending"], False),
            "v1_pending": (["visible", "pending"], ["visible", "visible"], False),
        }
        rcpt_vals: list[str] = []
        v1_vals: list[str] = []
        v2_vals: list[str] = []
        for name, (v1_states, v2_states, _) in cases.items():
            uid = _uid(name)
            rcpt_vals.append(f"('{uid}', '{sid}', '{domain}', '1', 'd-{name}', 2, 0, 0, 'pending', 1, '{ts}')")
            v1_vals.extend(f"('{sid}', '{uid}', '{st}')" for st in v1_states)
            v2_vals.extend(f"('{sid}', '{uid}', '{st}')" for st in v2_states)
        session.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(rcpt_vals))
        session.query(f"INSERT INTO `{v1_table}` VALUES " + ", ".join(v1_vals))
        session.query(f"INSERT INTO `{v2_table}` VALUES " + ", ".join(v2_vals))

        promoter = publication_reaper.clickhouse_derived_batch_promoter(_ChdbPromoterClient(session))
        for name, (_, _, should_promote) in cases.items():
            result = promoter.check(sid, domain, "1", _uid(name), 2)
            assert (result is not None) is should_promote, (domain, name, result)
    finally:
        for table in ("high_scale_batch_publications", v1_table, v2_table):
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        session.close()


@pytest.mark.no_postgres
def test_reaper_promotion_guards_pg_manifest_siblings_errors_and_ordering() -> None:
    from datetime import UTC, datetime

    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    sid = "svc-guard"
    orphan_mid = "arch-orphan"
    b_arch_req = publication_batch_id(orphan_mid, "request", "request")
    b_arch_derived = publication_batch_id(orphan_mid, "request", "origin_summary")
    cases = [
        ("b-sup-req", "origin_summary", "1", 1, ("raw/sup.gz",), "appended"),
        (b_arch_derived, "origin_summary", "1", 1, ("raw/arch.gz",), "appended"),
        ("b-no-keys", "origin_summary", "1", 1, None, "appended"),
        ("b-missing-src", "origin_summary", "1", 1, ("raw/miss.gz",), "source_missing"),
        ("b-digest-bad", "origin_summary", "1", 1, ("raw/dig.gz",), "appended"),
        ("b-status-bad", "origin_summary", "1", 1, ("raw/st.gz",), "appended"),
        ("b-none-pg", "origin_summary", "1", 1, ("raw/none.gz",), "appended"),
        ("b-promote-err", "origin_summary", "1", 1, ("raw/perr.gz",), "appended"),
        ("b-ok", "origin_summary", "1", 1, ("raw/ok.gz",), "appended"),
    ]
    manifests: dict[str, BatchManifest | None] = {
        "b-sup-req": BatchManifest("b-sup-req", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING),
        b_arch_derived: BatchManifest(b_arch_derived, sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING),
        "b-no-keys": BatchManifest("b-no-keys", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING),
        "b-missing-src": BatchManifest("b-missing-src", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING),
        "b-digest-bad": BatchManifest(
            "b-digest-bad", sid, "origin_summary", "1", "other", 1, PublicationStatus.PENDING
        ),
        "b-status-bad": BatchManifest("b-status-bad", sid, "origin_summary", "1", "d", 1, PublicationStatus.VISIBLE),
        "b-none-pg": None,
        "b-promote-err": BatchManifest("b-promote-err", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING),
        "b-ok": BatchManifest("b-ok", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING),
    }
    control = MagicMock()
    control.pending_publication_domains.return_value = ("origin_summary", "request")
    control.committed_archive_manifests.return_value = [(orphan_mid, "request", now)]
    control.publication_manifest_states.return_value = {
        b_arch_req: {
            "status": "pending",
            "domain": "request",
            "generation": "1",
            "age_seconds": 7200.0,
            "expected_rows": 5,
        },
        b_arch_derived: {
            "status": "pending",
            "domain": "origin_summary",
            "generation": "1",
            "age_seconds": 7200.0,
            "expected_rows": 1,
        },
    }
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_domains.return_value = {}
    control.pending_publication_manifests.return_value = [
        {
            "batch_id": bid,
            "domain": dom,
            "generation": gen,
            "expected_rows": exp,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": keys,
        }
        for bid, dom, gen, exp, keys, _ in cases
    ]
    control.source_statuses_for_keys.return_value = {keys[0]: st for _, _, _, _, keys, st in cases if keys is not None}
    control.has_settled_durable_sources_before.return_value = True
    control.publications_sharing_sources.return_value = [
        {
            "batch_id": "req-sup-1",
            "domain": "request",
            "generation": "1",
            "status": "superseded",
            "expected_rows": 5,
            "visible_rows": 0,
            "source_keys": ("raw/sup.gz",),
        }
    ]
    control.get_batch_manifest.side_effect = lambda bid: manifests.get(bid)
    control.mark_publications_visible.return_value = 1

    promoter = MagicMock()
    promoter.check.return_value = publication_reaper.PromotionCandidate(1, "d", 1)

    def _promote(_sid: str, _dom: str, _gen: str, uid: str, _cand) -> None:
        if uid == publication_batch_uuid(sid, "origin_summary", "1", "b-promote-err"):
            raise RuntimeError("ch write failed")

    promoter.promote.side_effect = _promote
    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        batch_promoter=promoter,
    )
    result = reaper.reap(sid, apply=True, grace_seconds=300.0)
    assert result.promoted == ("b-ok",)
    assert result.promoted_applied == 1
    assert result.kept == {"clickhouse_rows_present": len(cases) - 1, "sources_not_republished": 1}
    control.mark_publications_visible.assert_called_once_with(sid, {"b-ok": 1})

    # If publications_sharing_sources fails, fail closed without promoting anything.
    control.mark_publications_visible.reset_mock()
    control.publications_sharing_sources.side_effect = RuntimeError("pg blip")
    fail_res = reaper.reap(sid, apply=True, grace_seconds=300.0)
    assert fail_res.promoted == ()
    assert fail_res.promoted_applied == 0
    control.mark_publications_visible.assert_not_called()

    # If get_batch_manifest fails, fail closed without calling promote().
    promoter.promote.reset_mock()
    control.publications_sharing_sources.side_effect = None
    control.publications_sharing_sources.return_value = []
    control.get_batch_manifest.side_effect = RuntimeError("pg lookup failed")
    manifest_err_res = reaper.reap(sid, apply=True, grace_seconds=300.0)
    assert manifest_err_res.promoted == ()
    promoter.promote.assert_not_called()

    # reaper_from_environment wires batch_promoter.
    env_reaper = publication_reaper.reaper_from_environment(control, MagicMock())
    assert env_reaper is not None and env_reaper._batch_promoter is not None


@pytest.mark.no_postgres
def test_cli_reports_would_promote_on_dry_run_and_promotes_on_apply(monkeypatch: pytest.MonkeyPatch, capsys) -> None:
    from datetime import UTC, datetime

    chdb = pytest.importorskip("chdb.session")
    sid = "svc-cli-promote"
    bid = "b-cli-origin"
    uid = publication_batch_uuid(sid, "origin_summary", "1", bid)
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    session = chdb.Session()
    try:
        for table in ("high_scale_batch_publications", "origin_minute_summary"):
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        _create_receipt_table_chdb(session)
        _create_derived_chdb_table(session, "origin_minute_summary")
        ts = "2026-12-29 10:00:00.000"
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{uid}', '{sid}', 'origin_summary', '1', 'sha256:cli', 1, 0, 0, 'pending', 1, '{ts}')"
        )
        session.query(f"INSERT INTO origin_minute_summary VALUES ('{sid}', '{uid}', 'visible')")
        client = _ChdbPromoterClient(session)
        client.close = lambda: None  # type: ignore[attr-defined]

        manifest = BatchManifest(
            bid, sid, "origin_summary", "1", "sha256:cli", 1, PublicationStatus.PENDING, source_keys=("raw/c.gz",)
        )
        control = MagicMock()
        control.pending_publication_domains.return_value = ("origin_summary",)
        control.committed_archive_manifests.return_value = []
        control.publication_manifest_states.return_value = {}
        control.archive_manifest_domains_for_service.return_value = []
        control.archive_manifest_source_states.return_value = {}
        control.archive_manifest_domains.return_value = {}
        control.pending_publication_manifests.return_value = [
            {
                "batch_id": bid,
                "domain": "origin_summary",
                "generation": "1",
                "expected_rows": 1,
                "age_seconds": 7200.0,
                "updated_at": now,
                "source_keys": ("raw/c.gz",),
            }
        ]
        control.source_statuses_for_keys.return_value = {"raw/c.gz": "appended"}
        control.publications_sharing_sources.return_value = []
        control.get_batch_manifest.return_value = manifest
        control.mark_publications_visible.return_value = 1

        def _from_env(factory):
            helper = factory(client)
            helper._clickhouse_client = client
            return lambda: helper

        monkeypatch.setattr(
            publication_reaper,
            "_visible_receipts_from_environment",
            _from_env(publication_reaper.clickhouse_visible_receipts),
        )
        monkeypatch.setattr(
            publication_reaper,
            "_zero_rows_checker_from_environment",
            _from_env(publication_reaper.clickhouse_batch_has_no_rows),
        )
        monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: control)

        install_fake_pg_pool(monkeypatch)
        assert publication_reaper.main(["--service-id", sid, "--grace-seconds", "300"]) == 0
        dry_report = json.loads(capsys.readouterr().out)
        assert dry_report["would_promote"] == {"origin_summary": 1}
        assert dry_report["promoted"] == 0
        assert dry_report["kept"] == {}
        assert client.inserts == []
        control.mark_publications_visible.assert_not_called()

        assert publication_reaper.main(["--service-id", sid, "--grace-seconds", "300", "--apply"]) == 0
        apply_report = json.loads(capsys.readouterr().out)
        assert apply_report["would_promote"] == {"origin_summary": 1}
        assert apply_report["promoted"] == 1
        assert apply_report["kept"] == {}
        assert len(client.inserts) == 1
        control.mark_publications_visible.assert_called_once_with(sid, {bid: 1})
    finally:
        for table in ("high_scale_batch_publications", "origin_minute_summary"):
            session.query(f"DROP TABLE IF EXISTS `{table}`")
        session.close()


@pytest.mark.no_postgres
def test_drain_bounded_aggregates_promoted_counts() -> None:
    from datetime import UTC, datetime

    ts = datetime(2026, 12, 29, tzinfo=UTC)
    reaper = PublicationReaper(control=MagicMock(), visible_receipts=_no_receipts, interval_seconds=60.0)
    pages = iter(
        [
            publication_reaper.ReapResult(
                (),
                {},
                0,
                1,
                None,
                pending_cursor=(ts, "p1"),
                promoted=("b1",),
                promoted_applied=1,
                promoted_by_domain={"origin_summary": 1},
            ),
            publication_reaper.ReapResult(
                (),
                {},
                0,
                1,
                None,
                pending_cursor=None,
                promoted=("b2",),
                promoted_applied=1,
                promoted_by_domain={"network_dimensions": 1},
            ),
        ]
    )
    reaper.reap = MagicMock(side_effect=lambda *_a, **_kw: next(pages))  # type: ignore[method-assign]
    combined = reaper.drain_bounded("svc-drain", max_pages=3)
    assert combined is not None
    assert combined.promoted == ("b1", "b2")
    assert combined.promoted_applied == 2
    assert combined.promoted_by_domain == {"network_dimensions": 1, "origin_summary": 1}
    assert reaper._next_interval["svc-drain"] == 5.0


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "timeout_exc",
    [
        ClickHouseError("timeout", query_id="q-timeout"),
        ClickHouseError("server timeout", query_id="q-159", ch_code=159),
        ClickHouseError("request timeout", query_id="q-408", status_code=408),
        TimeoutError("timed out"),
    ],
)
def test_promote_verified_derived_batches_short_circuits_on_clickhouse_timeout(timeout_exc: Exception) -> None:
    from datetime import UTC, datetime

    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    sid = "svc-timeout"
    candidates = [
        ("b-ok", "origin_summary", "1", 1, ("raw/ok.gz",)),
        ("b-timeout", "request_aggregate", "1", 1, ("raw/t1.gz",)),
        ("b-skip-1", "request_aggregate", "1", 1, ("raw/t2.gz",)),
        ("b-skip-2", "request_aggregate", "1", 1, ("raw/t3.gz",)),
    ]
    control = MagicMock()
    control.pending_publication_domains.return_value = ("origin_summary", "request_aggregate")
    control.committed_archive_manifests.return_value = []
    control.publication_manifest_states.return_value = {}
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_domains.return_value = {}
    control.pending_publication_manifests.return_value = [
        {
            "batch_id": bid,
            "domain": dom,
            "generation": gen,
            "expected_rows": exp,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": keys,
        }
        for bid, dom, gen, exp, keys in candidates
    ]
    control.source_statuses_for_keys.return_value = {keys[0]: "appended" for _, _, _, _, keys in candidates}
    control.has_settled_durable_sources_before.return_value = True
    control.publications_sharing_sources.return_value = []
    control.get_batch_manifest.return_value = BatchManifest(
        "b-ok", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING
    )
    control.mark_publications_visible.return_value = 1

    checked: list[str] = []

    class _Promoter:
        def check(self, _sid: str, dom: str, _gen: str, uid: str, _exp: int):
            checked.append(uid)
            if dom == "origin_summary":
                return publication_reaper.PromotionCandidate(1, "d", 1)
            raise timeout_exc

        def promote(self, *_args: object) -> None:
            pass

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        batch_promoter=_Promoter(),
    )
    result = reaper.reap(sid, apply=True, grace_seconds=300.0)
    assert checked == [
        publication_batch_uuid(sid, "origin_summary", "1", "b-ok"),
        publication_batch_uuid(sid, "request_aggregate", "1", "b-timeout"),
    ]
    assert result.promoted == ("b-ok",)
    assert result.promoted_applied == 1
    assert result.kept == {"clickhouse_rows_present": 3}
    control.mark_publications_visible.assert_called_once_with(sid, {"b-ok": 1})

    # Verify the helper itself appends every remaining candidate to unprovable.
    from collections import Counter

    checked.clear()
    kept_direct: Counter[str] = Counter()
    unprovable_direct: list[str] = []
    direct_candidates = [
        (bid, {"domain": dom, "generation": gen, "expected_rows": exp, "source_keys": keys})
        for bid, dom, gen, exp, keys in candidates
    ]
    promoted_direct, _rows = reaper._promote_verified_derived_batches(
        sid,
        direct_candidates,
        archive_request_batches={},
        states={},
        apply=False,
        kept=kept_direct,
        unprovable=unprovable_direct,
    )
    assert promoted_direct == ["b-ok"]
    assert kept_direct == {"clickhouse_rows_present": 3}
    assert unprovable_direct == ["b-timeout", "b-skip-1", "b-skip-2"]


@pytest.mark.no_postgres
def test_promote_verified_derived_batches_continues_on_non_timeout_error() -> None:
    from datetime import UTC, datetime

    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    sid = "svc-non-timeout"
    candidates = [
        ("b-err", "origin_summary", "1", 1, ("raw/err.gz",)),
        ("b-ok", "origin_summary", "1", 1, ("raw/ok.gz",)),
    ]
    control = MagicMock()
    control.pending_publication_domains.return_value = ("origin_summary",)
    control.committed_archive_manifests.return_value = []
    control.publication_manifest_states.return_value = {}
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_domains.return_value = {}
    control.pending_publication_manifests.return_value = [
        {
            "batch_id": bid,
            "domain": dom,
            "generation": gen,
            "expected_rows": exp,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": keys,
        }
        for bid, dom, gen, exp, keys in candidates
    ]
    control.source_statuses_for_keys.return_value = {keys[0]: "appended" for _, _, _, _, keys in candidates}
    control.has_settled_durable_sources_before.return_value = True
    control.publications_sharing_sources.return_value = []
    control.get_batch_manifest.return_value = BatchManifest(
        "b-ok", sid, "origin_summary", "1", "d", 1, PublicationStatus.PENDING
    )
    control.mark_publications_visible.return_value = 1

    checked: list[str] = []

    class _Promoter:
        def check(self, _sid: str, _dom: str, _gen: str, uid: str, _exp: int):
            checked.append(uid)
            if uid == publication_batch_uuid(sid, "origin_summary", "1", "b-err"):
                raise RuntimeError("transient decode failure")
            return publication_reaper.PromotionCandidate(1, "d", 1)

        def promote(self, *_args: object) -> None:
            pass

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        batch_promoter=_Promoter(),
    )
    result = reaper.reap(sid, apply=True, grace_seconds=300.0)
    assert len(checked) == 2
    assert result.promoted == ("b-ok",)
    assert result.kept == {"clickhouse_rows_present": 1}


@pytest.mark.no_postgres
def test_try_service_lock_uses_autocommit_dedicated_namespace_and_releases_cleanly() -> None:
    import psycopg

    from backend.high_scale.postgres_control.control_plane import SERVICE_LOCK_SEED, SOURCE_FRONTIER_LOCK_SEED

    assert SERVICE_LOCK_SEED != SOURCE_FRONTIER_LOCK_SEED

    class _FakeCursor:
        def __init__(self, row: tuple[bool] | None) -> None:
            self._row = row

        def fetchone(self) -> tuple[bool] | None:
            return self._row

    class _FakeConnection:
        def __init__(self, acquired: bool, *, unlock_error: Exception | None = None) -> None:
            self.autocommit = False
            self.closed = False
            self.broken = False
            self._acquired = acquired
            self._unlock_error = unlock_error
            self.executed: list[tuple[str, tuple[object, ...]]] = []

        def execute(self, sql: str, params: tuple[object, ...]) -> _FakeCursor:
            self.executed.append((sql, params))
            if "pg_try_advisory_lock" in sql:
                return _FakeCursor((self._acquired,))
            if "pg_advisory_unlock" in sql and self._unlock_error is not None:
                raise self._unlock_error
            return _FakeCursor((True,))

        def close(self) -> None:
            self.closed = True

    class _FakePool:
        def __init__(self, conn: _FakeConnection) -> None:
            self._conn = conn
            self.in_ctx = False

        def connection(self, timeout: float | None = None):
            assert timeout is None
            pool = self

            class _Ctx:
                def __enter__(self) -> _FakeConnection:
                    pool.in_ctx = True
                    return pool._conn

                def __exit__(self, *_exc: object) -> None:
                    pool.in_ctx = False

            return _Ctx()

    def _make_control(conn: _FakeConnection) -> tuple[PostgresControlPlane, _FakePool]:
        control = object.__new__(PostgresControlPlane)
        pool = _FakePool(conn)
        control.pool = pool
        control.pool_timeout = None
        return control, pool

    conn_ok = _FakeConnection(acquired=True)
    control_ok, pool_ok = _make_control(conn_ok)
    with control_ok.try_service_lock("svc-1", "__deletion_sweep__") as locked:
        assert locked is True
        assert conn_ok.autocommit is True
        assert pool_ok.in_ctx is True
    assert conn_ok.autocommit is False
    assert conn_ok.closed is False
    assert pool_ok.in_ctx is False
    assert [params for _, params in conn_ok.executed] == [
        ("svc-1", "__deletion_sweep__", SERVICE_LOCK_SEED),
        ("svc-1", "__deletion_sweep__", SERVICE_LOCK_SEED),
    ]
    assert "pg_try_advisory_lock(hashtextextended(" in conn_ok.executed[0][0]
    assert "pg_advisory_unlock(hashtextextended(" in conn_ok.executed[1][0]

    # Busy lock returns the connection to the pool before yielding False and never calls unlock.
    conn_busy = _FakeConnection(acquired=False)
    control_busy, pool_busy = _make_control(conn_busy)
    with control_busy.try_service_lock("svc-1", "__deletion_sweep__") as locked:
        assert locked is False
        assert pool_busy.in_ctx is False
    assert len(conn_busy.executed) == 1
    assert conn_busy.autocommit is False

    # Exception inside the locked block still unlocks and restores autocommit.
    conn_exc = _FakeConnection(acquired=True)
    control_exc, _ = _make_control(conn_exc)
    with pytest.raises(RuntimeError, match="sweep boom"), control_exc.try_service_lock("svc-1", "__deletion_sweep__"):
        raise RuntimeError("sweep boom")
    assert len(conn_exc.executed) == 2
    assert conn_exc.autocommit is False
    assert conn_exc.closed is False

    # Unlock failure closes the connection so the pool discards a session that may still hold the lock.
    conn_unlock_err = _FakeConnection(acquired=True, unlock_error=psycopg.OperationalError("lost conn"))
    control_unlock_err, _ = _make_control(conn_unlock_err)
    with control_unlock_err.try_service_lock("svc-1", "__deletion_sweep__") as locked:
        assert locked is True
    assert conn_unlock_err.closed is True


@pytest.mark.no_postgres
def test_deletion_sweeper_skips_when_service_lock_busy_and_releases_on_exception() -> None:
    from contextlib import contextmanager

    events: list[str] = []

    class _LockControl:
        def __init__(self, locks: dict[str, bool], *, fail_sources: bool = False) -> None:
            self._locks = locks
            self._fail_sources = fail_sources
            self.slot_calls = 0

        @contextmanager
        def try_service_lock(self, service_id: str, name: str):
            acquired = self._locks[name]
            events.append(f"enter:{service_id}:{name}:{acquired}")
            try:
                yield acquired
            finally:
                events.append(f"exit:{service_id}:{name}")

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, min_interval_seconds: float) -> bool:
            self.slot_calls += 1
            return True

        def deletable_sources(self, service_id: str, *, limit: int):
            if self._fail_sources:
                raise RuntimeError("sources boom")
            return ()

    reaper = MagicMock(spec=PublicationReaper)
    ctrl_busy = _LockControl({"__deletion_sweep__": False, "__publication_reaper__": True})
    sweeper_busy = HighScaleDeletionSweeper(
        control=ctrl_busy,
        controller=MagicMock(),
        publication_reaper=reaper,
        min_sweep_interval_seconds=60.0,
    )
    from backend.high_scale.postgres_control.deletion import DeletionSweepResult

    assert sweeper_busy.sweep(service_id="svc") == DeletionSweepResult(0, 0)
    assert ctrl_busy.slot_calls == 0
    reaper.drain_bounded.assert_not_called()
    assert events == ["enter:svc:__deletion_sweep__:False", "exit:svc:__deletion_sweep__"]

    events.clear()
    ctrl_reaper_busy = _LockControl({"__deletion_sweep__": True, "__publication_reaper__": False})
    sweeper_reaper_busy = HighScaleDeletionSweeper(
        control=ctrl_reaper_busy,
        controller=MagicMock(),
        publication_reaper=reaper,
        min_sweep_interval_seconds=60.0,
    )
    sweeper_reaper_busy.sweep(service_id="svc")
    assert ctrl_reaper_busy.slot_calls == 1
    reaper.drain_bounded.assert_not_called()
    assert events == [
        "enter:svc:__deletion_sweep__:True",
        "enter:svc:__publication_reaper__:False",
        "exit:svc:__publication_reaper__",
        "exit:svc:__deletion_sweep__",
    ]

    events.clear()
    ctrl_err = _LockControl({"__deletion_sweep__": True, "__publication_reaper__": True}, fail_sources=True)
    sweeper_err = HighScaleDeletionSweeper(
        control=ctrl_err,
        controller=MagicMock(),
        publication_reaper=reaper,
        min_sweep_interval_seconds=60.0,
    )
    with pytest.raises(RuntimeError, match="sources boom"):
        sweeper_err.sweep(service_id="svc")
    assert events == ["enter:svc:__deletion_sweep__:True", "exit:svc:__deletion_sweep__"]


@pytest.mark.no_postgres
def test_reaper_keeps_unchecked_batches_unverified_without_fallthrough(monkeypatch: pytest.MonkeyPatch) -> None:
    from datetime import UTC, datetime

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    now = datetime(2026, 12, 31, 8, 0, tzinfo=UTC)
    sid = "svc-unchecked"
    b_empty, b_present, b_unchecked = "b-empty", "b-present", "b-unchecked"
    u_empty = publication_batch_uuid(sid, "origin_summary", "1", b_empty)
    u_present = publication_batch_uuid(sid, "origin_summary", "1", b_present)

    control = MagicMock()
    control.pending_publication_domains.return_value = ("origin_summary",)
    control.committed_archive_manifests.return_value = []
    control.publication_manifest_states.return_value = {}
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_domains.return_value = {}
    control.pending_publication_manifests.return_value = [
        {
            "batch_id": bid,
            "domain": "origin_summary",
            "generation": "1",
            "expected_rows": 5,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": (f"raw/{bid}.gz",),
        }
        for bid in (b_empty, b_present, b_unchecked)
    ]
    control.source_statuses_for_keys.return_value = {
        f"raw/{bid}.gz": "appended" for bid in (b_empty, b_present, b_unchecked)
    }
    control.has_settled_durable_sources_before.return_value = True
    control.publications_sharing_sources.return_value = []
    control.mark_publications_superseded.return_value = 1

    def _zero_checker(_sid: str, _dom: str, _uid: str) -> bool:
        return False

    def _batch(
        _sid: str,
        by_domain: dict[str, set[str]],
        *,
        max_chunks: int | None = None,  # noqa: ARG001
        checked_out: set[str] | None = None,
    ) -> frozenset[str]:
        assert checked_out is not None
        dom_uuids = by_domain["origin_summary"]
        checked_out.update({u_empty, u_present} & dom_uuids)
        return frozenset({u_empty} & dom_uuids)

    _batch._supports_max_chunks = True  # type: ignore[attr-defined]
    _batch._supports_checked_out = True  # type: ignore[attr-defined]
    _zero_checker.batch = _batch  # type: ignore[attr-defined]

    seen_siblings: list[str] = []
    seen_dup: list[str] = []
    seen_promote: list[str] = []

    class _Promoter:
        def check(self, _sid: str, _dom: str, _gen: str, uid: str, _exp: int):
            seen_promote.append(uid)
            return None

        def promote(self, *_args: object) -> None:
            raise AssertionError("should not promote")

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_zero_checker,
        duplicate_orphan_checker=lambda _s, _d, _g, uid: seen_dup.append(uid) or False,
        publication_receipts=lambda _s, _refs: {},
        batch_promoter=_Promoter(),
    )
    orig_siblings = reaper._republished_siblings

    def _spy_siblings(service_id: str, candidates):
        seen_siblings.extend(sorted(candidates))
        return orig_siblings(service_id, candidates)

    reaper._republished_siblings = _spy_siblings  # type: ignore[method-assign]
    result = reaper.reap(sid, apply=True, grace_seconds=300.0)

    assert result.superseded == (b_empty,)
    assert seen_siblings == [b_present]
    assert seen_promote == [u_present]
    assert seen_dup == []
    assert result.kept == {"clickhouse_rows_unverified": 1, "clickhouse_rows_present": 1}


@pytest.mark.no_postgres
def test_duplicate_orphan_checker_checks_frozen_v1_rows_against_request_facts_v2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import UUID

    chdb = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "false")

    sid = "svc-frozen-v1"
    b_orphan = str(UUID(int=1001))
    b_vis_v2 = str(UUID(int=1002))
    b_pend_v2 = str(UUID(int=1003))
    b_vis_v1_only = str(UUID(int=1004))
    e_dup = str(UUID(int=2001))
    e_only_v1 = str(UUID(int=2002))
    e_only_pend = str(UUID(int=2003))

    session = chdb.Session()
    try:
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id String, domain String, generation String, "
            "batch_digest String, expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
            "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), event_id UUID, "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
        )
        session.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), event_id UUID, batch_id UUID"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
        )
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{b_orphan}', '{sid}', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '2026-12-30 12:00:00.000'),"
            f"('{b_vis_v2}', '{sid}', 'request', '1', 'd', 1, 1, 1, 'visible', 2, '2026-12-30 12:00:01.000'),"
            f"('{b_pend_v2}', '{sid}', 'request', '1', 'd', 1, 0, 0, 'pending', 1, '2026-12-30 12:00:01.000'),"
            f"('{b_vis_v1_only}', '{sid}', 'request', '1', 'd', 1, 1, 1, 'visible', 2, '2026-12-30 12:00:01.000')"
        )
        # Orphan lives only in frozen v1; visible replacement lives in v2 with +500ms precision.
        session.query(
            "INSERT INTO request_facts VALUES "
            f"('{sid}', '2026-12-30 12:00:00.000', '{e_dup}', '{b_orphan}', 'pending'),"
            f"('{sid}', '2026-12-30 12:00:00.000', '{e_dup}', '{b_vis_v1_only}', 'visible')"
        )
        session.query(
            "INSERT INTO request_facts_v2 VALUES "
            f"('{sid}', '2026-12-30 12:00:00.500', '{e_dup}', '{b_vis_v2}'),"
            f"('{sid}', '2026-12-30 12:00:00.500', '{e_only_pend}', '{b_pend_v2}')"
        )

        checker = publication_reaper.clickhouse_batch_is_duplicate_orphan(_ChdbParamClient(session))
        assert checker(sid, "request", "1", b_orphan) is True

        # Row visible only in frozen v1 (not in v2) must fail closed.
        session.query("TRUNCATE TABLE request_facts_v2")
        assert checker(sid, "request", "1", b_orphan) is False

        # Non-visible batch in v2 must fail closed.
        session.query(
            f"INSERT INTO request_facts_v2 VALUES ('{sid}', '2026-12-30 12:00:00.500', '{e_dup}', '{b_pend_v2}')"
        )
        assert checker(sid, "request", "1", b_orphan) is False

        # Missing event_id in v2 must fail closed.
        session.query(
            f"INSERT INTO request_facts VALUES ('{sid}', '2026-12-30 12:00:00.000', '{e_only_v1}', '{b_orphan}', 'pending')"
        )
        session.query(
            f"INSERT INTO request_facts_v2 VALUES ('{sid}', '2026-12-30 12:00:00.500', '{e_dup}', '{b_vis_v2}')"
        )
        assert checker(sid, "request", "1", b_orphan) is False
    finally:
        session.close()


@pytest.mark.no_postgres
def test_receipt_retirer_emits_retired_only_for_never_visible_zero_row_pg_retired_batches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime

    chdb = pytest.importorskip("chdb.session")
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    now = datetime(2026, 12, 31, 8, 0, tzinfo=UTC)
    sid = "svc-retire-receipt"
    b_zero = "b-zero-sup"
    b_rows = "b-has-rows"
    b_old_zero = "b-old-retired-zero"
    b_old_rows = "b-old-retired-rows"
    b_seen_vis = "b-seen-visible"
    u_zero = publication_batch_uuid(sid, "request", "1", b_zero)
    u_rows = publication_batch_uuid(sid, "request", "1", b_rows)
    u_old_zero = publication_batch_uuid(sid, "request", "1", b_old_zero)
    u_old_rows = publication_batch_uuid(sid, "request", "1", b_old_rows)
    u_seen_vis = publication_batch_uuid(sid, "request", "1", b_seen_vis)

    session = chdb.Session()
    try:
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id String, domain String, generation String, "
            "batch_digest String, expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
            "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), event_id UUID, "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, event_id)"
        )
        old_ts = "2026-12-01 00:00:00.000"
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{u_zero}', '{sid}', 'request', '1', 'd-zero', 5, 0, 0, 'pending', 2, '{old_ts}'),"
            f"('{u_rows}', '{sid}', 'request', '1', 'd-rows', 5, 0, 0, 'pending', 1, '{old_ts}'),"
            f"('{u_old_zero}', '{sid}', 'request', '1', 'd-old-z', 3, 0, 0, 'pending', 1, '{old_ts}'),"
            f"('{u_old_rows}', '{sid}', 'request', '1', 'd-old-r', 3, 0, 0, 'pending', 1, '{old_ts}'),"
            f"('{u_seen_vis}', '{sid}', 'request', '1', 'd-vis', 3, 3, 1, 'visible', 1, '{old_ts}')"
        )
        # Separate INSERT keeps v1 'visible' and v2 'pending' in distinct parts before background merge.
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{u_seen_vis}', '{sid}', 'request', '1', 'd-vis', 3, 0, 0, 'pending', 2, '{old_ts}')"
        )
        session.query(
            "INSERT INTO request_facts VALUES "
            f"('{sid}', '{old_ts}', '00000000-0000-0000-0000-000000000001', '{u_rows}', 'pending'),"
            f"('{sid}', '{old_ts}', '00000000-0000-0000-0000-000000000002', '{u_old_rows}', 'pending')"
        )
        client = _ChdbPromoterClient(session)
        retirer = publication_reaper.clickhouse_batch_receipt_retirer(client)
        zero_checker = publication_reaper.clickhouse_batch_has_no_rows(client)

        control = MagicMock()
        control.pending_publication_domains.return_value = ("request",)
        control.committed_archive_manifests.return_value = []
        control.archive_manifest_source_states.return_value = {}
        control.archive_manifest_domains_for_service.return_value = []
        control.archive_manifest_domains.return_value = {}
        control.pending_publication_manifests.return_value = [
            {
                "batch_id": b_zero,
                "domain": "request",
                "generation": "1",
                "expected_rows": 5,
                "age_seconds": 7200.0,
                "updated_at": now,
                "source_keys": ("raw/zero.gz",),
            },
            {
                "batch_id": b_rows,
                "domain": "request",
                "generation": "1",
                "expected_rows": 5,
                "age_seconds": 7200.0,
                "updated_at": now,
                "source_keys": ("raw/rows.gz",),
            },
        ]
        control.source_statuses_for_keys.return_value = {"raw/zero.gz": "appended", "raw/rows.gz": "appended"}
        control.has_settled_durable_sources_before.return_value = True
        control.publication_manifest_states.return_value = {
            b_zero: {"status": "superseded"},
            b_rows: {"status": "abandoned"},
        }
        control.retired_publication_batch_uuids.return_value = frozenset({u_old_zero, u_old_rows, u_seen_vis})
        control.mark_publications_superseded.return_value = 1
        control.mark_publications_abandoned.return_value = 1

        reaper = PublicationReaper(
            control=control,
            visible_receipts=_no_receipts,
            zero_rows_checker=zero_checker,
            duplicate_orphan_checker=lambda _s, _d, _g, uid: uid == u_rows,
            receipt_retirer=retirer,
        )

        # Dry run never appends retired receipts.
        dry = reaper.reap(sid, apply=False, grace_seconds=300.0)
        assert dry.retired_receipts == 0
        assert client.inserts == []

        # Live run retires both freshly superseded zero-row and already-retired zero-row batches only.
        res = reaper.reap(sid, apply=True, grace_seconds=300.0)
        assert res.superseded == (b_rows, b_zero)
        assert res.retired_receipts == 2
        assert res.retired_receipts_by_domain == {"request": 2}
        rows = client.execute(
            "SELECT batch_id, argMax(publication_state, manifest_version) AS st, "
            "max(manifest_version) AS ver, argMax(visible_rows, manifest_version) AS vis, "
            "argMax(quorum_acked, manifest_version) AS ack "
            f"FROM high_scale_batch_publications WHERE service_id = '{sid}' GROUP BY batch_id"
        )
        by_id = {r["batch_id"]: r for r in rows}
        assert by_id[u_zero] == {"batch_id": u_zero, "st": "retired", "ver": 3, "vis": 0, "ack": 0}
        assert by_id[u_old_zero] == {"batch_id": u_old_zero, "st": "retired", "ver": 2, "vis": 0, "ack": 0}
        assert by_id[u_rows]["st"] == "pending"
        assert by_id[u_old_rows]["st"] == "pending"
        assert by_id[u_seen_vis]["st"] == "pending"

        # Backfill also runs when PG has zero pending domains left.
        control.pending_publication_domains.return_value = ()
        u_late = publication_batch_uuid(sid, "request", "1", "b-late-zero")
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{u_late}', '{sid}', 'request', '1', 'd-late', 1, 0, 0, 'pending', 1, '{old_ts}')"
        )
        control.retired_publication_batch_uuids.return_value = frozenset({u_late})
        idle_res = reaper.reap(sid, apply=True, grace_seconds=300.0)
        assert idle_res.retired_receipts == 1
        assert idle_res.retired_receipts_by_domain == {"request": 1}

        # Race where PG flipped to visible never emits retired.
        u_raced = publication_batch_uuid(sid, "request", "1", "b-raced")
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{u_raced}', '{sid}', 'request', '1', 'd-raced', 1, 0, 0, 'pending', 1, '{old_ts}')"
        )
        control.publication_manifest_states.return_value = {"b-raced": {"status": "visible"}}
        assert (
            reaper._retire_ch_receipts(
                sid,
                newly_retired_zero_row=[("b-raced", "request", "1")],
                grace_seconds=300.0,
            )
            == {}
        )
    finally:
        session.close()


@pytest.mark.no_postgres
def test_fetch_visible_receipt_rows_uses_service_id_in_prewhere() -> None:
    chdb = pytest.importorskip("chdb.session")
    sid = "svc-vis-prewhere"
    u_vis = publication_batch_uuid(sid, "request", "1", "b-vis")
    u_other_svc = publication_batch_uuid("svc-other", "request", "1", "b-vis")
    u_pend = publication_batch_uuid(sid, "request", "1", "b-pend")
    session = chdb.Session()
    try:
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_digest String, expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
            "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        session.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{u_vis}', '{sid}', 'request', '1', 'd1', 4, 4, 1, 'visible', 1, '2026-12-01 00:00:00.000'),"
            f"('{u_other_svc}', 'svc-other', 'request', '1', 'd2', 9, 9, 1, 'visible', 1, '2026-12-01 00:00:00.000'),"
            f"('{u_pend}', '{sid}', 'request', '1', 'd3', 4, 0, 0, 'pending', 1, '2026-12-01 00:00:00.000')"
        )
        seen_sql: list[str] = []
        base = _ChdbPromoterClient(session)

        class _RecordingClient:
            def execute(self, sql: str, params=None):
                seen_sql.append(sql)
                return base.execute(sql, params)

        vis = publication_reaper.clickhouse_visible_receipts(_RecordingClient())
        assert vis(sid, frozenset({u_vis, u_pend})) == {u_vis}
        assert vis.with_rows(sid, frozenset({u_vis, u_pend})) == {u_vis: 4}  # type: ignore[attr-defined]
        assert len(seen_sql) == 2
        assert all("PREWHERE service_id={service_id:String} AND batch_id IN (" in sql for sql in seen_sql)
    finally:
        session.close()


@pytest.mark.no_postgres
def test_retire_receipts_fair_per_domain_cursor_and_known_fresh_refs() -> None:
    chdb = pytest.importorskip("chdb.session")
    sid = "svc-retire-fair"
    old_ts = "2026-12-01 00:00:00.000"
    session = chdb.Session()
    try:
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_digest String, expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
            "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        assets_uids = sorted(publication_batch_uuid(sid, "assets_dims", "1", f"a-{i:03d}") for i in range(60))
        req_uids = sorted(publication_batch_uuid(sid, "request", "1", f"r-{i:03d}") for i in range(3))
        val_uids = sorted(publication_batch_uuid(sid, "value_summary", "1", f"v-{i:03d}") for i in range(2))
        values = (
            [f"('{u}', '{sid}', 'assets_dims', '1', 'da', 1, 0, 0, 'pending', 1, '{old_ts}')" for u in assets_uids]
            + [f"('{u}', '{sid}', 'request', '1', 'dr', 1, 0, 0, 'pending', 1, '{old_ts}')" for u in req_uids]
            + [f"('{u}', '{sid}', 'value_summary', '1', 'dv', 1, 0, 0, 'pending', 1, '{old_ts}')" for u in val_uids]
        )
        session.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(values))

        executed_sql: list[str] = []
        base = _ChdbPromoterClient(session)

        class _TrackingClient:
            def execute(self, sql: str, params=None):
                executed_sql.append(sql)
                return base.execute(sql, params)

            def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> int:
                return base.insert_rows(table, columns, rows)

        client = _TrackingClient()
        retirer = publication_reaper.clickhouse_batch_receipt_retirer(client)

        # Even with 60 pending assets_dims rows, request and value_summary are never starved.
        page, _ = retirer.list_pending_receipts(sid, min_age_seconds=300.0, limit=500)
        by_dom: dict[str, int] = {}
        for row in page:
            by_dom[row["domain"]] = by_dom.get(row["domain"], 0) + 1
        assert by_dom == {"assets_dims": 8, "request": 3, "value_summary": 2}

        # Partial zero-row evaluation (only 1 of 60 assets_dims checked) must NOT advance cursor past unchecked rows.
        pg_retired = {
            "assets_dims": frozenset(assets_uids),
            "request": frozenset(req_uids),
            "value_summary": frozenset(val_uids),
        }
        control = MagicMock()
        control.retired_publication_batch_uuids.side_effect = lambda _s, dom, since: pg_retired.get(dom, frozenset())  # noqa: ARG005
        # Pick fresh_ref as request[0], which is on the pending page, so known_receipts skips the extra SELECT.
        fresh_bid = "b-fresh-req"
        fresh_uid = req_uids[0]
        control.publication_manifest_states.return_value = {fresh_bid: {"status": "superseded"}}

        allow_only_first_asset = True

        def _zero_single(service_id: str, domain: str, batch_uuid: str) -> bool:  # noqa: ARG001
            return True

        def _zero_batch(
            service_id: str,  # noqa: ARG001
            by_domain: dict[str, set[str]],
            *,
            max_chunks: int | None = None,  # noqa: ARG001
            checked_out: set[str] | None = None,
        ) -> frozenset[str]:
            dom, uids = next(iter(by_domain.items()))
            ordered = sorted(uids)
            if dom == "assets_dims" and allow_only_first_asset:
                checked = set(ordered[:1])
            else:
                checked = set(ordered)
            if checked_out is not None:
                checked_out.update(checked)
            return frozenset(checked)

        _zero_batch._supports_max_chunks = True  # type: ignore[attr-defined]
        _zero_batch._supports_checked_out = True  # type: ignore[attr-defined]
        _zero_single.batch = _zero_batch  # type: ignore[attr-defined]

        reaper = PublicationReaper(
            control=control,
            visible_receipts=_no_receipts,
            zero_rows_checker=_zero_single,
            receipt_retirer=retirer,
        )

        # Monkeypatch publication_batch_uuid lookup for fresh_bid only by inserting directly with matching bid.
        # Use fresh_bid whose deterministic UUID is not in req_uids, plus verify known_receipts reuse via spy.
        seen_known: list[tuple[list[tuple[str, str, str]], dict | None]] = []
        orig_retire = retirer.retire_receipts

        def _spy_retire(service_id: str, refs, *, known_receipts=None):
            seen_known.append((list(refs), dict(known_receipts) if known_receipts is not None else None))
            return orig_retire(service_id, refs, known_receipts=known_receipts)

        retirer.retire_receipts = _spy_retire  # type: ignore[method-assign]
        executed_sql.clear()
        with pytest.MonkeyPatch.context() as mp:
            orig_uuid = publication_reaper.publication_batch_uuid
            mp.setattr(
                publication_reaper,
                "publication_batch_uuid",
                lambda s, d, g, b: fresh_uid if b == fresh_bid else orig_uuid(s, d, g, b),
            )
            mp.setattr(
                publication_reaper,
                "_retire_start_batch_id",
                lambda _s, _b: "00000000-0000-0000-0000-000000000000",
            )
            counts_1 = reaper._retire_ch_receipts(
                sid,
                newly_retired_zero_row=[(fresh_bid, "request", "1")],
                grace_seconds=300.0,
            )

        assert counts_1 == {"assets_dims": 1, "request": 3, "value_summary": 2}
        # fresh_refs received known_receipts containing fresh_uid so zero redundant SELECT GROUP BY ran.
        assert seen_known[0][0] == [("request", "1", fresh_uid)]
        assert seen_known[0][1] is not None and ("request", "1", fresh_uid) in seen_known[0][1]
        assert sum("GROUP BY domain, generation, batch_id" in sql for sql in executed_sql) == 1
        # Cursor for assets_dims stopped at assets_uids[0] (NOT assets_uids[49]).
        assert reaper._retire_domain_cursors[sid]["assets_dims"] == ("1", assets_uids[0])
        assert "request" not in reaper._retire_domain_cursors[sid]
        assert "value_summary" not in reaper._retire_domain_cursors[sid]

        # Next sweep checks remaining 59 assets_dims in pages of 8 (per_domain_limit = 2 * 4) without dropping any!
        allow_only_first_asset = False
        counts_2 = reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0)
        assert counts_2 == {"assets_dims": 8}
        assert reaper._retire_domain_cursors[sid]["assets_dims"] == ("1", assets_uids[8])

        remaining_retired = counts_2["assets_dims"]
        for _ in range(8):
            c = reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0)
            remaining_retired += c.get("assets_dims", 0)
            if "assets_dims" not in reaper._retire_domain_cursors.get(sid, {}):
                break
        assert remaining_retired == 59
        assert "assets_dims" not in reaper._retire_domain_cursors.get(sid, {})
    finally:
        session.close()


@pytest.mark.no_postgres
def test_retire_receipts_rotates_domains_and_stops_cursor_on_budget_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    chdb = pytest.importorskip("chdb.session")
    sid = "svc-retire-budget"
    old_ts = "2026-12-01 00:00:00.000"
    monkeypatch.setattr(publication_reaper, "_MAX_RETIRED_RECEIPTS_PER_SWEEP", 3)
    session = chdb.Session()
    try:
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_digest String, expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
            "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        assets_uids = sorted(publication_batch_uuid(sid, "assets_dims", "1", f"a-{i}") for i in range(4))
        req_uids = sorted(publication_batch_uuid(sid, "request", "1", f"r-{i}") for i in range(4))
        values = [
            f"('{u}', '{sid}', 'assets_dims', '1', 'da', 1, 0, 0, 'pending', 1, '{old_ts}')" for u in assets_uids
        ] + [f"('{u}', '{sid}', 'request', '1', 'dr', 1, 0, 0, 'pending', 1, '{old_ts}')" for u in req_uids]
        session.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(values))

        client = _ChdbPromoterClient(session)
        retirer = publication_reaper.clickhouse_batch_receipt_retirer(client)
        control = MagicMock()
        pg_retired = {"assets_dims": frozenset(assets_uids), "request": frozenset(req_uids)}
        control.retired_publication_batch_uuids.side_effect = lambda _s, dom, since: pg_retired.get(dom, frozenset())  # noqa: ARG005

        def _all_empty(_s: str, _d: str, _u: str) -> bool:
            return True

        reaper = PublicationReaper(
            control=control,
            visible_receipts=_no_receipts,
            zero_rows_checker=_all_empty,
            receipt_retirer=retirer,
        )
        # Sweep 1 retires all 3 assets_dims allowed by budget=3; request is untouched and next turn starts at request.
        c1 = reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0)
        assert c1 == {"assets_dims": 3}
        assert "request" not in reaper._retire_domain_cursors[sid]
        # Sweep 2 rotates to request first (does NOT starve behind assets_dims[3]).
        c2 = reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0)
        assert c2 == {"request": 3}
        # Sweep 3 finishes both domains.
        c3 = reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0)
        assert c3 == {"assets_dims": 1, "request": 1}
    finally:
        session.close()


@pytest.mark.no_postgres
def test_duplicate_orphan_checker_prewhere_stats_and_timeout_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace
    from uuid import UUID

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    uid = str(UUID(int=99))
    seen: list[tuple[str, object]] = []

    class _RealLikeClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict | None = None, *, settings=None):  # noqa: ARG002
            seen.append((sql, settings))
            if len(seen) == 1:
                return [
                    {
                        "receipt_rows": 1,
                        "visible_receipt_rows": 0,
                        "latest_publication_state": "pending",
                        "latest_visible_rows": 0,
                        "latest_quorum_acked": 0,
                    }
                ]
            if len(seen) == 2:
                return [
                    {
                        "total_rows": 1,
                        "invalid_rows": 0,
                        "min_ts": "2026-12-28 06:10:17.843",
                        "max_ts": "2026-12-28 06:10:17.843",
                    }
                ]
            return [{"orphan_rows": 1, "unmatched_rows": 0}]

    assert publication_reaper.clickhouse_batch_is_duplicate_orphan(_RealLikeClient())("svc-a", "request", "1", uid)
    assert "PREWHERE service_id={service_id:String} AND batch_id={batch_id:UUID}" in seen[1][0]
    assert seen[1][1] == {"max_execution_time": "60"}
    assert seen[2][1] == {"max_execution_time": "60"}


@pytest.mark.no_postgres
def test_reaper_duplicate_orphan_negative_backoff_reset_cap_and_timeout_short_circuit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import UTC, datetime

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    clock = [1000.0]
    ts1 = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    ts2 = datetime(2026, 12, 1, 12, 5, tzinfo=UTC)
    batch_ids = [f"b-req-{i}" for i in range(7)]

    control = MagicMock()
    control.pending_publication_domains.return_value = ("request",)
    control.committed_archive_manifests.return_value = []
    control.publication_manifest_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains.return_value = {}
    rows = [
        {
            "batch_id": bid,
            "domain": "request",
            "generation": "1",
            "expected_rows": 5,
            "age_seconds": 7200.0,
            "updated_at": ts1,
            "source_keys": (f"raw/req/{bid}.gz",),
        }
        for bid in batch_ids
    ]
    control.pending_publication_manifests.return_value = rows
    control.source_statuses_for_keys.return_value = {f"raw/req/{bid}.gz": "appended" for bid in batch_ids}

    calls: list[str] = []
    raise_timeout_for: set[str] = set()
    uuid_to_bid = {publication_batch_uuid("svc-a", "request", "1", bid): bid for bid in batch_ids}

    def _dup_check(_sid: str, _dom: str, _gen: str, uid: str) -> bool:
        bid = uuid_to_bid[uid]
        calls.append(bid)
        if bid in raise_timeout_for:
            raise TimeoutError("clickhouse timed out")
        return False

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        duplicate_orphan_checker=_dup_check,
        clock=lambda: clock[0],
    )

    # Sweep 1: capped at 5 checks; batches 0..4 enter 5m (300s) backoff.
    res1 = reaper.reap("svc-a", apply=False, grace_seconds=300.0)
    assert calls == batch_ids[:5]
    assert res1.kept == {"clickhouse_rows_present": 7}

    # Sweep 2 inside 300s: skips backed-off 0..4 and checks remaining 5..6.
    calls.clear()
    clock[0] = 1010.0
    reaper.reap("svc-a", apply=False, grace_seconds=300.0)
    assert calls == batch_ids[5:]

    # Updating updated_at on batch 0 resets its backoff immediately.
    calls.clear()
    rows[0]["updated_at"] = ts2
    reaper.reap("svc-a", apply=False, grace_seconds=300.0)
    assert calls == [batch_ids[0]]

    # Exponential backoff progression on batch 0: 300s -> 900s -> 3600s -> 21600s.
    reaper_exp = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        duplicate_orphan_checker=_dup_check,
        clock=lambda: clock[0],
    )
    calls.clear()
    clock[0] = 0.0
    assert reaper_exp._is_duplicate_orphan("svc-a", "request", "1", batch_ids[0], updated_at=ts1) is False
    for wait_s in (300.0, 900.0, 3600.0, 21600.0):
        clock[0] += wait_s - 1.0
        assert reaper_exp._is_duplicate_orphan("svc-a", "request", "1", batch_ids[0], updated_at=ts1) is False
        assert len(calls) == 1
        calls.clear()
        clock[0] += 1.0
        assert reaper_exp._is_duplicate_orphan("svc-a", "request", "1", batch_ids[0], updated_at=ts1) is False
        assert len(calls) == 1

    # Timeout short-circuits remaining duplicate-orphan checks in the same sweep.
    calls.clear()
    clock[0] = 10000.0
    raise_timeout_for.add(batch_ids[1])
    reaper_to = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=lambda _s, _d, _u: False,
        duplicate_orphan_checker=_dup_check,
        clock=lambda: clock[0],
    )
    res_to = reaper_to.reap("svc-a", apply=False, grace_seconds=300.0)
    assert calls == batch_ids[:2]
    assert res_to.kept == {"clickhouse_rows_present": 7}


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_caches_present_ttl_and_low_slow_threshold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import UUID

    b_empty, b_present = str(UUID(int=91)), str(UUID(int=92))
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    now = 100.0
    monkeypatch.setattr(publication_reaper.time, "monotonic", lambda: now)
    calls: list[str] = []
    durations: list[float] = []
    present_ids: set[str] = {b_present}

    class _Client:
        def execute(self, sql: str, params: dict | None = None, *, settings=None):  # noqa: ARG002
            nonlocal now
            calls.append(sql)
            if durations:
                now += durations.pop(0)
            if "row_count" in sql:
                uid = (params or {}).get("batch_id", "")
                return [{"row_count": 3 if uid in present_ids else 0}]
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": bid} for bid in present_ids if bid in raw_ids]

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    chunks_used: dict[str, int] = {}
    assert checker.batch("svc-p", {"request": {b_empty, b_present}}, chunks_used_out=chunks_used) == frozenset(
        {b_empty}
    )  # type: ignore[attr-defined]
    assert len(calls) == 1
    assert chunks_used == {"request": 1}

    # Within 6h TTL, b_present is answered from cache with zero ClickHouse queries and 0 chunks used.
    calls.clear()
    chunks_used.clear()
    now = 21699.0
    assert checker.batch("svc-p", {"request": {b_present}}, chunks_used_out=chunks_used) == frozenset()  # type: ignore[attr-defined]
    assert calls == []
    assert chunks_used == {}
    assert checker("svc-p", "request", b_present) is False
    assert calls == []

    # After 6h TTL expires, re-queries ClickHouse (fail-closed -> self-healing).
    now = 21701.0
    present_ids.clear()
    assert checker("svc-p", "request", b_present) is True
    assert len(calls) == 1

    # 1.2s scan triggers the lowered 0.5s slow-scan threshold -> 30s backoff floor.
    calls.clear()
    durations.append(1.2)
    assert checker.batch("svc-p", {"request": {b_empty}}) == frozenset({b_empty})  # type: ignore[attr-defined]
    assert len(calls) == 1
    now += 29.0
    assert checker.batch("svc-p", {"request": {b_empty}}) == frozenset()  # type: ignore[attr-defined]
    assert len(calls) == 1


@pytest.mark.no_postgres
def test_publication_receipts_and_retirer_group_by_domain_generation_prewhere() -> None:
    from uuid import UUID

    u1, u2, u3 = (str(UUID(int=i)) for i in (101, 102, 103))
    seen: list[tuple[str, dict]] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None):
            seen.append((sql, dict(params or {})))
            dom = (params or {})["domain"]
            gen = (params or {})["generation"]
            return [
                {
                    "domain": dom,
                    "generation": gen,
                    "batch_id": u1 if dom == "request" else u3,
                    "receipt_rows": 1,
                    "visible_receipt_rows": 0,
                    "latest_publication_state": "pending",
                    "latest_expected_rows": 1,
                    "latest_visible_rows": 0,
                    "latest_quorum_acked": 0,
                    "latest_batch_digest": "d",
                    "latest_manifest_version": 1,
                }
            ]

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> int:  # noqa: ARG002
            return len(rows)

    refs = {("request", "1", u1), ("request", "1", u2), ("assets_dims", "2", u3)}
    lookup = publication_reaper.clickhouse_publication_receipts(_Client())
    found = lookup("svc-r", frozenset(refs))
    assert set(found) == {("request", "1", u1), ("assets_dims", "2", u3)}
    assert len(seen) == 2
    for sql, params in seen:
        assert (
            "PREWHERE service_id={service_id:String} AND domain={domain:String} "
            "AND generation={generation:String} "
            "AND batch_id >= {min_bid:String} AND batch_id <= {max_bid:String} "
            "AND batch_id IN {batch_ids:Array(String)} "
            "GROUP BY domain, generation, batch_id"
        ) in sql
        assert "WHERE batch_id IN" not in sql
        assert params["service_id"] == "svc-r"
        if params["domain"] == "request":
            assert params["min_bid"] == u1 and params["max_bid"] == u2
        else:
            assert params["min_bid"] == u3 and params["max_bid"] == u3

    seen.clear()
    retirer = publication_reaper.clickhouse_batch_receipt_retirer(_Client())
    assert retirer.retire_receipts("svc-r", sorted(refs)) == {"assets_dims": 1, "request": 1}
    assert len(seen) == 2
    assert all(
        "PREWHERE service_id={service_id:String} AND domain={domain:String} "
        "AND generation={generation:String} "
        "AND batch_id >= {min_bid:String} AND batch_id <= {max_bid:String} "
        "AND batch_id IN {batch_ids:Array(String)}" in sql
        for sql, _ in seen
    )


@pytest.mark.no_postgres
def test_publication_receipts_chunks_sorted_at_50_with_pk_bounds_and_timeout() -> None:
    import ast
    from uuid import UUID

    class _Transport:
        pass

    class _Http:
        _transport = _Transport()

    calls: list[tuple[str, dict, dict | None]] = []

    class _RealLikeClient:
        _http = _Http()

        def execute(self, sql: str, params: dict | None = None, settings: dict | None = None):
            p = dict(params or {})
            calls.append((sql, p, settings))
            batch_ids = ast.literal_eval(p["batch_ids"])
            return [
                {
                    "domain": p["domain"],
                    "generation": p["generation"],
                    "batch_id": batch_ids[0],
                    "receipt_rows": 1,
                    "visible_receipt_rows": 0,
                    "latest_publication_state": "pending",
                    "latest_expected_rows": 1,
                    "latest_visible_rows": 0,
                    "latest_quorum_acked": 0,
                }
            ]

    raw_uuids = [str(UUID(int=i)).upper() if i % 3 == 0 else str(UUID(int=i)) for i in range(125, 0, -1)]
    other_uid = str(UUID(int=999)).upper()
    refs = {("request", "1", u) for u in raw_uuids} | {("value_summary", "2", other_uid)}
    lookup = publication_reaper.clickhouse_publication_receipts(_RealLikeClient())
    found = lookup("svc-chunk", frozenset(refs))

    assert len(calls) == 4
    req_chunks: list[list[str]] = []
    for sql, params, settings in calls:
        assert (
            "PREWHERE service_id={service_id:String} AND domain={domain:String} "
            "AND generation={generation:String} "
            "AND batch_id >= {min_bid:String} AND batch_id <= {max_bid:String} "
            "AND batch_id IN {batch_ids:Array(String)} "
            "GROUP BY domain, generation, batch_id"
        ) in sql
        assert settings == {"max_execution_time": "60"}
        chunk = ast.literal_eval(params["batch_ids"])
        assert 1 <= len(chunk) <= 50
        assert chunk == sorted(u.lower() for u in chunk)
        assert params["min_bid"] == chunk[0]
        assert params["max_bid"] == chunk[-1]
        if params["domain"] == "request":
            req_chunks.append(chunk)
        else:
            assert chunk == [other_uid.lower()]

    assert [len(c) for c in req_chunks] == [50, 50, 25]
    assert req_chunks[0][-1] < req_chunks[1][0] and req_chunks[1][-1] < req_chunks[2][0]
    assert len(found) == 4


@pytest.mark.no_postgres
def test_prove_republished_siblings_prefilters_before_fetching_receipts() -> None:
    def _vis_receipt(rows: int) -> dict[str, int | str]:
        return {
            "receipt_rows": 2,
            "visible_receipt_rows": 1,
            "latest_publication_state": "visible",
            "latest_expected_rows": rows,
            "latest_visible_rows": rows,
            "latest_quorum_acked": 1,
        }

    def _pending_receipt(rows: int) -> dict[str, int | str]:
        return {
            "receipt_rows": 1,
            "visible_receipt_rows": 0,
            "latest_publication_state": "pending",
            "latest_expected_rows": rows,
            "latest_visible_rows": 0,
            "latest_quorum_acked": 0,
        }

    control = MagicMock()
    seen_refs: list[frozenset[tuple[str, str, str]]] = []
    receipt_map: dict[tuple[str, str, str], dict[str, int | str]] = {}

    def _read_receipts(_sid: str, refs):
        seen_refs.append(frozenset(refs))
        return {r: receipt_map[r] for r in refs if r in receipt_map}

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        publication_receipts=_read_receipts,
    )
    siblings = {
        "b-orphan-vs": {
            "domain": "value_summary",
            "generation": "1",
            "expected_rows": 2,
            "source_keys": ("raw/a",),
        },
        "b-orphan-assets": {
            "domain": "assets_dims",
            "generation": "1",
            "expected_rows": 4,
            "source_keys": ("raw/b",),
        },
    }
    base_related = [
        {
            "batch_id": "b-req-sup-a",
            "domain": "request",
            "generation": "1",
            "status": "superseded",
            "expected_rows": 3,
            "visible_rows": 0,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-req-sup-b",
            "domain": "request",
            "generation": "1",
            "status": "superseded",
            "expected_rows": 5,
            "visible_rows": 0,
            "source_keys": ("raw/b",),
        },
    ]
    control.source_accepted_rows.return_value = {"raw/a": 3, "raw/b": 5, "raw/z": 7}

    # Case 1: no PG-complete request attempt -> skip ClickHouse entirely.
    control.publications_sharing_sources.return_value = [
        *base_related,
        {
            "batch_id": "b-req-bad",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-vs-no-req",
            "domain": "value_summary",
            "generation": "2",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
    ]
    assert reaper._prove_republished_siblings("svc-pf", siblings, _read_receipts) == frozenset()
    assert seen_refs == []

    # Case 2: complete request attempts overlapping an orphan key are kept (even with 0 derived rows),
    # while unrelated request rows and mismatched-domain/cmcd rows are skipped before ClickHouse.
    req_b_uid = publication_batch_uuid("svc-pf", "request", "5", "b-req-b")
    orphan_vs_uid = publication_batch_uuid("svc-pf", "value_summary", "1", "b-orphan-vs")
    orphan_assets_uid = publication_batch_uuid("svc-pf", "assets_dims", "1", "b-orphan-assets")
    control.publications_sharing_sources.return_value = [
        *base_related,
        {
            "batch_id": "b-req-z",
            "domain": "request",
            "generation": "4",
            "status": "visible",
            "expected_rows": 7,
            "visible_rows": 7,
            "source_keys": ("raw/z",),
        },
        {
            "batch_id": "b-vs-z",
            "domain": "value_summary",
            "generation": "4",
            "status": "visible",
            "expected_rows": 7,
            "visible_rows": 7,
            "source_keys": ("raw/z",),
        },
        {
            "batch_id": "b-req-b",
            "domain": "request",
            "generation": "5",
            "status": "visible",
            "expected_rows": 5,
            "visible_rows": 5,
            "source_keys": ("raw/b",),
        },
        {
            "batch_id": "b-vs-wrong-dom",
            "domain": "value_summary",
            "generation": "5",
            "status": "visible",
            "expected_rows": 5,
            "visible_rows": 5,
            "source_keys": ("raw/b",),
        },
        {
            "batch_id": "b-cmcd-a",
            "domain": "cmcd",
            "generation": "5",
            "status": "visible",
            "expected_rows": 5,
            "visible_rows": 5,
            "source_keys": ("raw/b",),
        },
    ]
    assert reaper._prove_republished_siblings("svc-pf", siblings, _read_receipts) == frozenset()
    assert seen_refs == [
        frozenset(
            {
                ("request", "5", req_b_uid),
                ("value_summary", "1", orphan_vs_uid),
                ("assets_dims", "1", orphan_assets_uid),
            }
        )
    ]
    seen_refs.clear()

    # Case 3: mix of valid and noise rows -> only valid viable refs and orphan refs are fetched.
    control.publications_sharing_sources.return_value = [
        *control.publications_sharing_sources.return_value,
        {
            "batch_id": "b-req-2",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 3,
            "visible_rows": 3,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-req-2-bad-ledger",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 99,
            "visible_rows": 99,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-vs-2",
            "domain": "value_summary",
            "generation": "2",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-cmcd-2",
            "domain": "cmcd",
            "generation": "2",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-vs-3-incomplete",
            "domain": "value_summary",
            "generation": "3",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
    ]
    req_2_uid = publication_batch_uuid("svc-pf", "request", "2", "b-req-2")
    vs_2_uid = publication_batch_uuid("svc-pf", "value_summary", "2", "b-vs-2")
    receipt_map = {
        ("request", "2", req_2_uid): _vis_receipt(3),
        ("value_summary", "2", vs_2_uid): _vis_receipt(2),
        ("value_summary", "1", orphan_vs_uid): _pending_receipt(2),
        ("assets_dims", "1", orphan_assets_uid): _pending_receipt(4),
    }
    assert reaper._prove_republished_siblings("svc-pf", siblings, _read_receipts) == frozenset({"b-orphan-vs"})
    assert seen_refs == [
        frozenset(
            {
                ("request", "5", req_b_uid),
                ("request", "2", req_2_uid),
                ("value_summary", "2", vs_2_uid),
                ("value_summary", "1", orphan_vs_uid),
                ("assets_dims", "1", orphan_assets_uid),
            }
        )
    ]


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_publication_receipts_chdb_explain_and_parity(enable_analyzer: int) -> None:
    from uuid import UUID

    chdb = pytest.importorskip("chdb.session")
    session = chdb.Session()
    try:
        session.query("DROP TABLE IF EXISTS high_scale_batch_publications")
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
            "generation String, batch_digest String, expected_rows UInt64, visible_rows UInt64, "
            "quorum_acked UInt8, publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC'), "
            "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1, "
            "INDEX idx_updated_at updated_at TYPE minmax GRANULARITY 4"
            ") ENGINE = ReplacingMergeTree(manifest_version) "
            "ORDER BY (service_id, domain, generation, batch_id) "
            "SETTINGS index_granularity = 16"
        )
        all_uids = sorted(str(UUID(int=1000 + i * 17)) for i in range(200))
        values: list[str] = []
        for idx, uid in enumerate(all_uids):
            values.append(f"('{uid}', 'svc-x', 'request', '1', 'd', 5, 0, 0, 'pending', 1, '2026-12-01 12:00:00.000')")
            if idx % 2 == 0:
                values.append(
                    f"('{uid}', 'svc-x', 'request', '1', 'd', 5, 5, 1, 'visible', 2, '2026-12-01 12:01:00.000')"
                )
        # Distractor rows sharing batch_id under different service/domain/generation.
        values.append(
            f"('{all_uids[0]}', 'other', 'request', '1', 'd', 9, 9, 1, 'visible', 3, '2026-12-01 12:02:00.000')"
        )
        values.append(f"('{all_uids[0]}', 'svc-x', 'cmcd', '1', 'd', 9, 9, 1, 'visible', 3, '2026-12-01 12:02:00.000')")
        values.append(
            f"('{all_uids[0]}', 'svc-x', 'request', '2', 'd', 9, 9, 1, 'visible', 3, '2026-12-01 12:02:00.000')"
        )
        session.query("INSERT INTO high_scale_batch_publications VALUES " + ",".join(values))
        session.query("OPTIMIZE TABLE high_scale_batch_publications FINAL")
        session.query(f"SET enable_analyzer = {enable_analyzer}")

        class _ExplainChdbClient(_ChdbParamClient):
            def __init__(self, sess) -> None:
                super().__init__(sess)
                self.explains: list[str] = []

            def execute(self, sql: str, params: dict | None = None) -> list[dict]:
                import re

                bound = sql
                for name, value in (params or {}).items():
                    if name == "batch_ids":
                        bound = re.sub(r"\{batch_ids:Array\(String\)\}", lambda _m, v=value: str(v), bound)
                    else:
                        escaped = str(value).replace("\\", "\\\\").replace("'", "\\'")
                        bound = re.sub(rf"\{{{re.escape(name)}:String\}}", lambda _m, e=escaped: f"'{e}'", bound)
                plan_raw = self._session.query(f"EXPLAIN indexes = 1 {bound}", "TabSeparatedRaw")
                self.explains.append(plan_raw.bytes().decode("utf-8"))
                return super().execute(sql, params)

        client = _ExplainChdbClient(session)
        target_indices = range(10, 70)  # 60 UUIDs -> chunks of 50 and 10, mixing visible and pending
        target_uids = [all_uids[i] for i in target_indices]
        refs = frozenset(("request", "1", uid) for uid in target_uids)
        lookup = publication_reaper.clickhouse_publication_receipts(client)
        found = lookup("svc-x", refs)

        assert set(found) == refs
        assert len(client.explains) == 2
        for plan in client.explains:
            assert "PrimaryKey" in plan
            assert "idx_batch_id" in plan
            assert "Granules:" in plan
        for i in target_indices:
            row = found[("request", "1", all_uids[i])]
            if i % 2 == 0:
                assert row["latest_publication_state"] == "visible"
                assert row["latest_visible_rows"] == 5
                assert row["latest_quorum_acked"] == 1
            else:
                assert row["latest_publication_state"] == "pending"
                assert row["latest_visible_rows"] == 0
    finally:
        session.query("DROP TABLE IF EXISTS high_scale_batch_publications")
        session.close()


@pytest.mark.no_postgres
def test_prove_republished_siblings_caches_confirmed_visible_receipts_with_ttl() -> None:
    clock = [100.0]
    control = MagicMock()
    control.publications_sharing_sources.return_value = [
        {
            "batch_id": "b-req-sup",
            "domain": "request",
            "generation": "1",
            "status": "superseded",
            "expected_rows": 3,
            "visible_rows": 0,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-req-vis",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 3,
            "visible_rows": 3,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-dom-vis",
            "domain": "value_summary",
            "generation": "2",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
    ]
    control.source_accepted_rows.return_value = {"raw/a": 3}

    seen_refs: list[frozenset[tuple[str, str, str]]] = []
    req_vis_uid = publication_batch_uuid("svc-c", "request", "2", "b-req-vis")
    dom_vis_uid = publication_batch_uuid("svc-c", "value_summary", "2", "b-dom-vis")
    orphan_uid = publication_batch_uuid("svc-c", "value_summary", "1", "b-orphan")
    receipt_map = {
        ("request", "2", req_vis_uid): {
            "receipt_rows": 2,
            "visible_receipt_rows": 1,
            "latest_publication_state": "visible",
            "latest_expected_rows": 3,
            "latest_visible_rows": 3,
            "latest_quorum_acked": 1,
        },
        ("value_summary", "2", dom_vis_uid): {
            "receipt_rows": 2,
            "visible_receipt_rows": 1,
            "latest_publication_state": "visible",
            "latest_expected_rows": 2,
            "latest_visible_rows": 2,
            "latest_quorum_acked": 1,
        },
        ("value_summary", "1", orphan_uid): {
            "receipt_rows": 1,
            "visible_receipt_rows": 0,
            "latest_publication_state": "pending",
            "latest_expected_rows": 2,
            "latest_visible_rows": 0,
            "latest_quorum_acked": 0,
        },
    }

    def _read_receipts(_sid: str, refs):
        seen_refs.append(frozenset(refs))
        return {r: receipt_map[r] for r in refs if r in receipt_map}

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        publication_receipts=_read_receipts,
        clock=lambda: clock[0],
    )
    siblings = {
        "b-orphan": {
            "domain": "value_summary",
            "generation": "1",
            "expected_rows": 2,
            "source_keys": ("raw/a",),
        }
    }
    assert reaper._prove_republished_siblings("svc-c", siblings, _read_receipts) == frozenset({"b-orphan"})
    assert seen_refs[0] == frozenset(
        {("request", "2", req_vis_uid), ("value_summary", "2", dom_vis_uid), ("value_summary", "1", orphan_uid)}
    )

    # Within 30m TTL, only the orphan receipt is re-fetched; visible replacement receipts are cached.
    clock[0] = 1000.0
    assert reaper._prove_republished_siblings("svc-c", siblings, _read_receipts) == frozenset({"b-orphan"})
    assert seen_refs[1] == frozenset({("value_summary", "1", orphan_uid)})

    # After 30m TTL expires, visible replacement receipts are re-fetched.
    clock[0] = 1901.0
    assert reaper._prove_republished_siblings("svc-c", siblings, _read_receipts) == frozenset({"b-orphan"})
    assert seen_refs[2] == frozenset(
        {("request", "2", req_vis_uid), ("value_summary", "2", dom_vis_uid), ("value_summary", "1", orphan_uid)}
    )


@pytest.mark.no_postgres
def test_zero_progress_cursors_fall_back_from_catchup_interval() -> None:
    from datetime import UTC, datetime

    ts = datetime(2026, 12, 31, tzinfo=UTC)
    clock = [100.0]
    reaper = PublicationReaper(
        control=MagicMock(),
        visible_receipts=_no_receipts,
        interval_seconds=60.0,
        clock=lambda: clock[0],
    )
    reaper.reap = MagicMock(  # type: ignore[method-assign]
        side_effect=lambda *_a, **_kw: publication_reaper.ReapResult((), {}, 0, 10, None, pending_cursor=(ts, "p1"))
    )

    # drain_bounded spending multiple zero-progress pages backs off immediately to interval_seconds (60s).
    res = reaper.drain_bounded("svc-stuck", max_pages=3)
    assert res is not None
    assert res.pending_cursor == (ts, "p1")
    assert reaper._next_interval["svc-stuck"] == 60.0

    # Two consecutive zero-progress single-page sweeps also back off to 60s.
    reaper2 = PublicationReaper(
        control=MagicMock(),
        visible_receipts=_no_receipts,
        interval_seconds=60.0,
        clock=lambda: clock[0],
    )
    reaper2.reap = MagicMock(  # type: ignore[method-assign]
        side_effect=lambda *_a, **_kw: publication_reaper.ReapResult((), {}, 0, 10, None, pending_cursor=(ts, "p1"))
    )
    assert reaper2.maybe_reap("svc-stuck2") is not None
    assert reaper2._next_interval["svc-stuck2"] == 5.0
    clock[0] += 5.0
    assert reaper2.maybe_reap("svc-stuck2") is not None
    assert reaper2._next_interval["svc-stuck2"] == 5.0
    clock[0] += 5.0
    assert reaper2.maybe_reap("svc-stuck2") is not None
    assert reaper2._next_interval["svc-stuck2"] == 60.0


@pytest.mark.no_postgres
def test_reap_does_not_let_retire_receipts_double_spend_zero_row_chunks() -> None:
    from datetime import UTC, datetime
    from uuid import UUID

    now = datetime(2026, 12, 31, 8, 0, tzinfo=UTC)
    sid = "svc-budget"
    b_ids = [f"b-req-{i}" for i in range(60)]
    old_uids = [str(UUID(int=500 + i)) for i in range(5)]

    control = MagicMock()
    control.pending_publication_domains.return_value = ("request",)
    control.committed_archive_manifests.return_value = []
    control.publication_manifest_states.return_value = {}
    control.archive_manifest_domains_for_service.return_value = []
    control.archive_manifest_source_states.return_value = {}
    control.archive_manifest_domains.return_value = {}
    control.pending_publication_manifests.return_value = [
        {
            "batch_id": bid,
            "domain": "request",
            "generation": "1",
            "expected_rows": 5,
            "age_seconds": 7200.0,
            "updated_at": now,
            "source_keys": (f"raw/req/{bid}.gz",),
        }
        for bid in b_ids
    ]
    control.source_statuses_for_keys.return_value = {f"raw/req/{bid}.gz": "appended" for bid in b_ids}
    control.retired_publication_batch_uuids.return_value = frozenset(old_uids)

    zero_calls: list[str] = []

    def _zero_single(_s: str, _d: str, _u: str) -> bool:
        return False

    def _zero_batch(
        _s: str,
        by_domain: dict[str, set[str]],
        *,
        max_chunks: int | None = None,  # noqa: ARG001
        checked_out: set[str] | None = None,
        chunks_used_out: dict[str, int] | None = None,
    ) -> frozenset[str]:
        dom, uids = next(iter(by_domain.items()))
        zero_calls.append(f"{dom}:{len(uids)}")
        if checked_out is not None:
            checked_out.update(sorted(uids)[:50])
        if chunks_used_out is not None:
            chunks_used_out[dom] = 2
        return frozenset()

    _zero_batch._supports_max_chunks = True  # type: ignore[attr-defined]
    _zero_batch._supports_checked_out = True  # type: ignore[attr-defined]
    _zero_batch._supports_chunks_used = True  # type: ignore[attr-defined]
    _zero_single.batch = _zero_batch  # type: ignore[attr-defined]

    retirer = MagicMock()
    retirer.list_pending_receipts.return_value = (
        [
            {
                "domain": "request",
                "generation": "1",
                "batch_id": uid,
                "earliest_updated_at": now,
            }
            for uid in old_uids
        ],
        None,
    )
    retirer.retire_receipts.return_value = {}

    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_zero_single,
        receipt_retirer=retirer,
    )
    res = reaper.reap(sid, apply=True, grace_seconds=300.0)
    assert res.retired_receipts == 0
    assert zero_calls == ["request:60"]
    retirer.retire_receipts.assert_not_called()
    assert sid not in reaper._retire_domain_cursors or "request" not in reaper._retire_domain_cursors[sid]


@pytest.mark.no_postgres
def test_prove_republished_siblings_allows_absent_derived_row_and_fails_closed() -> None:
    def _vis_receipt(rows: int) -> dict[str, int | str]:
        return {
            "receipt_rows": 2,
            "visible_receipt_rows": 1,
            "latest_publication_state": "visible",
            "latest_expected_rows": rows,
            "latest_visible_rows": rows,
            "latest_quorum_acked": 1,
        }

    def _pending_receipt(rows: int) -> dict[str, int | str]:
        return {
            "receipt_rows": 1,
            "visible_receipt_rows": 0,
            "latest_publication_state": "pending",
            "latest_expected_rows": rows,
            "latest_visible_rows": 0,
            "latest_quorum_acked": 0,
        }

    sid = "svc-absent-derived"
    siblings = {
        "b-orphan-ah": {
            "domain": "assets_hotspots",
            "generation": "1",
            "expected_rows": 3,
            "source_keys": ("raw/a", "raw/b"),
        },
        "b-orphan-ps": {
            "domain": "performance_scatter",
            "generation": "1",
            "expected_rows": 5,
            "source_keys": ("raw/c",),
        },
    }
    related = [
        {
            "batch_id": "b-req-sup-1",
            "domain": "request",
            "generation": "1",
            "status": "superseded",
            "expected_rows": 10,
            "visible_rows": 0,
            "source_keys": ("raw/a", "raw/b"),
        },
        {
            "batch_id": "b-req-sup-2",
            "domain": "request",
            "generation": "1",
            "status": "superseded",
            "expected_rows": 7,
            "visible_rows": 0,
            "source_keys": ("raw/c",),
        },
        {
            "batch_id": "b-req-rep-a",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 4,
            "visible_rows": 4,
            "source_keys": ("raw/a",),
        },
        {
            "batch_id": "b-ah-rep-a",
            "domain": "assets_hotspots",
            "generation": "2",
            "status": "visible",
            "expected_rows": 2,
            "visible_rows": 2,
            "source_keys": ("raw/a",),
        },
        # Replacement covering raw/b has NO assets_hotspots row in PG.
        {
            "batch_id": "b-req-rep-b",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 6,
            "visible_rows": 6,
            "source_keys": ("raw/b",),
        },
        # Replacement covering raw/c has NO performance_scatter row anywhere (0 sibling rows for the domain).
        {
            "batch_id": "b-req-rep-c",
            "domain": "request",
            "generation": "2",
            "status": "visible",
            "expected_rows": 7,
            "visible_rows": 7,
            "source_keys": ("raw/c",),
        },
    ]
    base_receipts = {
        ("request", "2", publication_batch_uuid(sid, "request", "2", "b-req-rep-a")): _vis_receipt(4),
        ("assets_hotspots", "2", publication_batch_uuid(sid, "assets_hotspots", "2", "b-ah-rep-a")): _vis_receipt(2),
        ("request", "2", publication_batch_uuid(sid, "request", "2", "b-req-rep-b")): _vis_receipt(6),
        ("request", "2", publication_batch_uuid(sid, "request", "2", "b-req-rep-c")): _vis_receipt(7),
        ("assets_hotspots", "1", publication_batch_uuid(sid, "assets_hotspots", "1", "b-orphan-ah")): _pending_receipt(
            3
        ),
        (
            "performance_scatter",
            "1",
            publication_batch_uuid(sid, "performance_scatter", "1", "b-orphan-ps"),
        ): _pending_receipt(5),
    }

    def _run(
        *,
        presence=(dict(), set()),
        receipt_overrides=None,
        accepted_rows=None,
        extra_related=(),
        drop_presence_attr: bool = False,
    ) -> frozenset[str]:
        control = MagicMock()
        control.publications_sharing_sources.return_value = [*related, *extra_related]
        control.source_accepted_rows.return_value = accepted_rows or {"raw/a": 4, "raw/b": 6, "raw/c": 7}
        if drop_presence_attr:
            del control.derived_publication_presence
        else:
            control.derived_publication_presence.return_value = presence
        rmap = dict(base_receipts)
        if receipt_overrides:
            rmap.update(receipt_overrides)
        reaper = PublicationReaper(
            control=control,
            visible_receipts=_no_receipts,
            publication_receipts=lambda _s, refs: {r: rmap[r] for r in refs if r in rmap},
        )
        return reaper._prove_republished_siblings(sid, siblings, reaper._publication_receipts)  # type: ignore[arg-type]

    # (a) Partial (b-orphan-ah) and zero-sibling (b-orphan-ps) orphans are both proven when PG has no row for them.
    assert _run() == frozenset({"b-orphan-ah", "b-orphan-ps"})

    # (b) Existing row in PG (pending/abandoned/unconfirmed/manifest-linked) fails closed.
    assert _run(presence=({"assets_hotspots": {("2", frozenset({"raw/b"}))}}, set())) == frozenset({"b-orphan-ps"})
    assert _run(presence=({}, {("performance_scatter", "b-req-rep-c")})) == frozenset({"b-orphan-ah"})
    assert _run(
        extra_related=(
            {
                "batch_id": "b-ps-rep-c-short",
                "domain": "performance_scatter",
                "generation": "2",
                "status": "visible",
                "expected_rows": 4,
                "visible_rows": 3,
                "source_keys": ("raw/c",),
            },
        )
    ) == frozenset({"b-orphan-ah"})
    assert _run(
        receipt_overrides={
            (
                "assets_hotspots",
                "2",
                publication_batch_uuid(sid, "assets_hotspots", "2", "b-ah-rep-a"),
            ): _pending_receipt(2)
        }
    ) == frozenset({"b-orphan-ps"})

    # (c) Replacement request not CH-confirmed or failing matches_ledger fails closed.
    assert _run(
        receipt_overrides={
            ("request", "2", publication_batch_uuid(sid, "request", "2", "b-req-rep-b")): _pending_receipt(6)
        }
    ) == frozenset({"b-orphan-ps"})
    assert _run(accepted_rows={"raw/a": 4, "raw/b": 99, "raw/c": 7}) == frozenset({"b-orphan-ps"})

    # (d) Orphan receipt must still be never-visible with matching latest_expected_rows.
    assert _run(
        receipt_overrides={
            (
                "performance_scatter",
                "1",
                publication_batch_uuid(sid, "performance_scatter", "1", "b-orphan-ps"),
            ): _vis_receipt(5)
        }
    ) == frozenset({"b-orphan-ah"})
    assert _run(
        receipt_overrides={
            (
                "performance_scatter",
                "1",
                publication_batch_uuid(sid, "performance_scatter", "1", "b-orphan-ps"),
            ): _pending_receipt(9)
        }
    ) == frozenset({"b-orphan-ah"})

    # (e) Missing or malformed derived_publication_presence fails closed for absent-row fallback.
    assert _run(drop_presence_attr=True) == frozenset()
    assert _run(presence="malformed") == frozenset()


@pytest.mark.no_postgres
def test_derived_publication_presence_queries_all_statuses_and_manifest_ids() -> None:
    from contextlib import contextmanager

    from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
    from backend.high_scale.postgres_control import control_plane as cp_mod

    mid = "manifest-req-1"
    req_bid = build_batch_id_from_manifest_id(mid)
    ah_bid = build_batch_id_from_manifest_id(f"{mid}:assets_hotspots")
    executed: list[tuple[str, tuple[object, ...]]] = []

    class _FakeCur:
        def __init__(self, rows):
            self._rows = rows

        def fetchall(self):
            return self._rows

    class _FakeConn:
        def execute(self, sql: str, params=()):
            executed.append((sql, tuple(params)))
            if "SELECT domain, generation, source_keys_json" in sql:
                return _FakeCur([("assets_hotspots", "2", '["raw/b"]')])
            if "SELECT DISTINCT am.manifest_id" in sql:
                return _FakeCur([(mid,), ("manifest-unrelated",)])
            if "SELECT batch_id FROM high_scale_publication_manifests" in sql:
                return _FakeCur([(ah_bid,)])
            return _FakeCur([])

    class _FakeControl:
        @contextmanager
        def transaction(self, *, read_only: bool = False):
            assert read_only is True
            yield _FakeConn()

        derived_publication_presence = cp_mod.PostgresControlPlane.derived_publication_presence

    present, blocked = _FakeControl().derived_publication_presence(
        "svc-1", ("assets_hotspots",), ("2",), ("raw/b",), (req_bid,)
    )
    assert present == {"assets_hotspots": {("2", frozenset({"raw/b"}))}}
    assert blocked == {("assets_hotspots", req_bid)}
    q1_sql = next(sql for sql, _ in executed if "SELECT domain, generation, source_keys_json" in sql)
    assert "status=" not in q1_sql and "status IN" not in q1_sql
    assert "source_keys_json IS NOT NULL AND source_keys_json::jsonb ?| %s" in q1_sql


@pytest.mark.no_postgres
def test_retire_receipts_advances_past_non_empty_head_across_restarts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(publication_reaper, "_NO_ROWS_BLOOM_PROBE_THRESHOLD", 25)
    chdb = pytest.importorskip("chdb.session")
    sid = "svc-retire-head-stuck"
    old_ts = "2026-12-01 00:00:00.000"
    session = chdb.Session()
    try:
        session.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_digest String, expected_rows UInt64, visible_rows UInt64, quorum_acked UInt8, "
            "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
            "manifest_version UInt64, updated_at DateTime64(3, 'UTC')"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        # First 50 lowest UUIDs are non-empty head batches across two generations; 60 higher UUIDs are zero-row.
        all_uids = sorted(publication_batch_uuid(sid, "request", "1", f"b-{i:04d}") for i in range(110))
        non_empty_uids = set(all_uids[:50])
        zero_row_uids = set(all_uids[50:])
        values = [
            f"('{u}', '{sid}', 'request', '{'1' if idx % 2 == 0 else '2'}', 'd', 1, 0, 0, 'pending', 1, '{old_ts}')"
            for idx, u in enumerate(all_uids)
        ]
        session.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(values))

        client = _ChdbPromoterClient(session)
        retirer = publication_reaper.clickhouse_batch_receipt_retirer(client)
        control = MagicMock()
        control.retired_publication_batch_uuids.return_value = frozenset(all_uids)

        retired_seen: set[str] = set()
        orig_retire = retirer.retire_receipts

        def _track_retire(service_id: str, refs, *, known_receipts=None):
            for _dom, _gen, uid in refs:
                assert uid not in non_empty_uids, f"non-empty batch {uid} must never be retired"
                retired_seen.add(uid)
            return orig_retire(service_id, refs, known_receipts=known_receipts)

        retirer.retire_receipts = _track_retire  # type: ignore[method-assign]

        def _zero_single(_s: str, _d: str, uid: str) -> bool:
            return uid in zero_row_uids

        # Simulate a fresh pod / lock rotation on every sweep advancing wall_clock by 60s.
        wall = [1_700_000_000.0]
        for _ in range(40):
            if retired_seen == zero_row_uids:
                break
            reaper = PublicationReaper(
                control=control,
                visible_receipts=_no_receipts,
                zero_rows_checker=_zero_single,
                receipt_retirer=retirer,
                wall_clock=lambda w=wall: w[0],
            )
            reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0)
            wall[0] += 60.0

        assert retired_seen == zero_row_uids

        # Confirm single-pod multi-generation wrap-around visits every remaining non-empty row and clears state.
        reaper_wrap = PublicationReaper(
            control=control,
            visible_receipts=_no_receipts,
            zero_rows_checker=_zero_single,
            receipt_retirer=retirer,
            wall_clock=lambda: 1_700_005_000.0,
        )
        # 50 non-empty rows remain (== per_domain_limit): sweep 1 reads all 50, sweep 2 hits end and clears cursors.
        assert reaper_wrap._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
        assert "request" in reaper_wrap._retire_domain_cursors[sid]
        assert "request" in reaper_wrap._retire_domain_wraps[sid]
        assert reaper_wrap._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
        assert "request" not in reaper_wrap._retire_domain_cursors[sid]
        assert "request" not in reaper_wrap._retire_domain_wraps[sid]
    finally:
        session.close()


@pytest.mark.no_postgres
def test_list_pending_receipts_restricts_to_pending_keys_and_forwards_in_order() -> None:
    calls: list[tuple[str, dict[str, object] | None, dict[str, str] | None]] = []

    class _Client:
        def execute(
            self, sql: str, params: dict[str, object] | None = None, *, settings: dict[str, str] | None = None
        ) -> list[dict[str, object]]:
            calls.append((sql, params, settings))
            return []

    retirer = publication_reaper.clickhouse_batch_receipt_retirer(_Client())
    assert retirer.list_pending_receipts(
        "svc-1",
        min_age_seconds=300.0,
        limit=50,
        domain_after={"request": ("1", "00000000-0000-0000-0000-000000000001")},
    ) == ([], None)
    assert len(calls) == 1
    sql, _params, settings = calls[0]
    assert "WHERE (domain, generation, batch_id) IN (" in sql
    assert "AND publication_state = 'pending'" in sql
    assert ") AND NOT (" in sql
    assert settings == {"optimize_aggregation_in_order": "1"}


@pytest.mark.no_postgres
def test_retire_receipts_backs_off_confirmed_non_empty_and_advances_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sid = "svc-retire-backoff"
    uids = sorted(publication_batch_uuid(sid, "request", "1", f"b-{i:03d}") for i in range(4))
    u0, u1, u2, u3 = uids
    monkeypatch.setattr(publication_reaper, "_NO_ROWS_MAX_CHUNKS_PER_SWEEP", 1)
    monkeypatch.setattr(publication_reaper, "_NO_ROWS_BLOOM_PROBE_THRESHOLD", 2)

    all_rows: list[dict[str, object]] = [
        {"domain": "request", "generation": "1", "batch_id": u0, "latest_manifest_version": 1},
        {"domain": "request", "generation": "1", "batch_id": u1, "latest_manifest_version": 1},
        {"domain": "request", "generation": "1", "batch_id": u2, "latest_manifest_version": 1},
    ]
    empty_uids: set[str] = {u2}
    retired: list[str] = []
    probed: list[list[str]] = []

    class _Retirer:
        def list_pending_receipts(
            self,
            _service_id: str,
            *,
            min_age_seconds: float,  # noqa: ARG002
            limit: int = 500,  # noqa: ARG002
            per_domain_limit: int | None = None,
            domain_after=None,
            domain_wrap_start=None,  # noqa: ARG002
            default_wrap_start=None,  # noqa: ARG002
        ):
            rows = [r for r in all_rows if r["batch_id"] not in retired]
            if domain_after and "request" in domain_after:
                after_key = domain_after["request"]
                rows = [r for r in rows if (str(r["generation"]), str(r["batch_id"])) > after_key]
            cap = per_domain_limit if per_domain_limit is not None else len(rows)
            return rows[:cap], None

        def retire_receipts(self, _service_id: str, refs, *, known_receipts=None):  # noqa: ARG002
            for _dom, _gen, uid in refs:
                retired.append(uid)
            return {"request": len(refs)} if refs else {}

    def _zero_single(_s: str, _d: str, uid: str) -> bool:
        return uid in empty_uids

    def _zero_batch(
        _s: str,
        by_domain: dict[str, set[str]],
        *,
        max_chunks: int | None = None,  # noqa: ARG002
        checked_out: set[str] | None = None,
    ) -> frozenset[str]:
        uids_in = sorted(by_domain["request"])
        probed.append(uids_in)
        if checked_out is not None:
            checked_out.update(uids_in)
        return frozenset(uid for uid in uids_in if uid in empty_uids)

    _zero_batch._supports_max_chunks = True  # type: ignore[attr-defined]
    _zero_batch._supports_checked_out = True  # type: ignore[attr-defined]
    _zero_single.batch = _zero_batch  # type: ignore[attr-defined]

    control = MagicMock()
    control.retired_publication_batch_uuids.side_effect = lambda _s, _d, since: frozenset(uids)  # noqa: ARG005
    now = [100.0]
    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_zero_single,
        receipt_retirer=_Retirer(),
        clock=lambda: now[0],
    )

    # Sweep 1: probes [u0, u1], caches both as non-empty, advances cursor to u1.
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [[u0, u1]]
    assert reaper._retire_domain_cursors[sid]["request"] == ("1", u1)

    # Sweep 2: resumes after u1, probes and retires u2, clears cursor.
    now[0] += 60.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {"request": 1}
    assert probed == [[u0, u1], [u2]]
    assert "request" not in reaper._retire_domain_cursors[sid]

    # Sweep 3: starts from head again, skips backed-off [u0, u1] with zero probes, still advances cursor to u1.
    now[0] += 60.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [[u0, u1], [u2]]
    assert reaper._retire_domain_cursors[sid]["request"] == ("1", u1)

    # Sweep 4: mixes backed-off u0 with newly added empty u3 in the same page.
    all_rows[:] = [
        {"domain": "request", "generation": "1", "batch_id": u0, "latest_manifest_version": 1},
        {"domain": "request", "generation": "1", "batch_id": u3, "latest_manifest_version": 1},
    ]
    empty_uids.add(u3)
    reaper._retire_domain_cursors.pop(sid, None)
    now[0] = 100.0 + 21599.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {"request": 1}
    assert probed == [[u0, u1], [u2], [u3]]
    assert retired == [u2, u3]
    # Page had 2 rows == per_domain_limit (2), so cursor advances past both to u3; next empty page clears it.
    assert reaper._retire_domain_cursors[sid]["request"] == ("1", u3)
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert "request" not in reaper._retire_domain_cursors[sid]


@pytest.mark.no_postgres
def test_retire_receipts_nonempty_backoff_invalidates_on_manifest_version_delete_gen_and_expiry() -> None:
    from backend.core.clickhouse.client import bump_batch_delete_generation

    sid = "svc-retire-inv"
    u0 = publication_batch_uuid(sid, "request", "1", "b-inv")
    row_version = [1]
    empty_uids: set[str] = set()
    retired: list[str] = []
    probed: list[str] = []

    class _Retirer:
        def list_pending_receipts(
            self,
            _service_id: str,
            *,
            min_age_seconds: float,  # noqa: ARG002
            limit: int = 500,  # noqa: ARG002
            per_domain_limit: int | None = None,  # noqa: ARG002
            domain_after=None,  # noqa: ARG002
            domain_wrap_start=None,  # noqa: ARG002
            default_wrap_start=None,  # noqa: ARG002
        ):
            if u0 in retired:
                return [], None
            return [
                {"domain": "request", "generation": "1", "batch_id": u0, "latest_manifest_version": row_version[0]}
            ], None

        def retire_receipts(self, _service_id: str, refs, *, known_receipts=None):  # noqa: ARG002
            for _dom, _gen, uid in refs:
                retired.append(uid)
            return {"request": len(refs)} if refs else {}

    def _zero(_s: str, _d: str, uid: str) -> bool:
        probed.append(uid)
        return uid in empty_uids

    control = MagicMock()
    control.retired_publication_batch_uuids.return_value = frozenset({u0})
    now = [100.0]
    reaper = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_zero,
        receipt_retirer=_Retirer(),
        clock=lambda: now[0],
    )
    key = (sid, "request", "1", u0)

    # Initial probe caches u0 for 6h.
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [u0]
    assert key in reaper._retire_nonempty_backoff

    # 1s before expiry: still backed off.
    now[0] = 100.0 + 21599.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [u0]

    # Manifest version bump invalidates immediately.
    row_version[0] = 2
    now[0] = 200.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [u0, u0]

    # Same version is skipped again.
    now[0] = 300.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [u0, u0]

    # batch_delete_generation bump invalidates immediately.
    bump_batch_delete_generation()
    now[0] = 400.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [u0, u0, u0]

    # Same delete_gen is skipped until 6h expires at 400.0 + 21600.0.
    now[0] = 400.0 + 21599.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert probed == [u0, u0, u0]

    # At exact 6h expiry, re-probes, retires, and evicts from backoff cache.
    empty_uids.add(u0)
    now[0] = 400.0 + 21600.0
    assert reaper._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {"request": 1}
    assert probed == [u0, u0, u0, u0]
    assert key not in reaper._retire_nonempty_backoff

    # Confirm newly_retired_zero_row evicts a pre-populated backoff entry upon retirement.
    fresh_bid = "b-fresh-evict"
    fresh_uid = publication_batch_uuid(sid, "request", "1", fresh_bid)
    fresh_key = (sid, "request", "1", fresh_uid)
    reaper._retire_nonempty_backoff[fresh_key] = (1, 0, now[0] + 21600.0)
    control.publication_manifest_states.return_value = {fresh_bid: {"status": "superseded"}}
    assert reaper._retire_ch_receipts(
        sid,
        newly_retired_zero_row=[(fresh_bid, "request", "1")],
        grace_seconds=300.0,
    ) == {"request": 1}
    assert fresh_key not in reaper._retire_nonempty_backoff


@pytest.mark.no_postgres
def test_retire_receipts_nonempty_backoff_never_caches_errors_or_unchecked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sid = "svc-retire-err"
    u_checked, u_aborted = sorted(
        (publication_batch_uuid(sid, "request", "1", "b-0"), publication_batch_uuid(sid, "request", "1", "b-1"))
    )
    rows = [
        {"domain": "request", "generation": "1", "batch_id": u_checked, "latest_manifest_version": 1},
        {"domain": "request", "generation": "1", "batch_id": u_aborted, "latest_manifest_version": 1},
    ]
    retired: list[str] = []

    class _Retirer:
        def list_pending_receipts(
            self,
            _service_id: str,
            *,
            min_age_seconds: float,  # noqa: ARG002
            limit: int = 500,  # noqa: ARG002
            per_domain_limit: int | None = None,  # noqa: ARG002
            domain_after=None,  # noqa: ARG002
            domain_wrap_start=None,  # noqa: ARG002
            default_wrap_start=None,  # noqa: ARG002
        ):
            return [r for r in rows if r["batch_id"] not in retired], None

        def retire_receipts(self, _service_id: str, refs, *, known_receipts=None):  # noqa: ARG002
            for _dom, _gen, uid in refs:
                retired.append(uid)
            return {"request": len(refs)} if refs else {}

    control = MagicMock()
    control.retired_publication_batch_uuids.return_value = frozenset({u_checked, u_aborted})

    # 1. Single-UUID checker raising must not populate backoff.
    def _boom_single(_s: str, _d: str, _u: str) -> bool:
        raise RuntimeError("ch timeout")

    reaper_single = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_boom_single,
        receipt_retirer=_Retirer(),
    )
    assert reaper_single._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert len(reaper_single._retire_nonempty_backoff) == 0

    # 2. Batch checker raising must not populate backoff.
    def _noop_single(_s: str, _d: str, _u: str) -> bool:
        raise AssertionError("batch should be used")

    def _boom_batch(_s: str, _by_dom, *, max_chunks=None, checked_out=None):  # noqa: ARG001
        raise RuntimeError("ch down")

    _boom_batch._supports_max_chunks = True  # type: ignore[attr-defined]
    _boom_batch._supports_checked_out = True  # type: ignore[attr-defined]
    _noop_single.batch = _boom_batch  # type: ignore[attr-defined]
    reaper_batch = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_noop_single,
        receipt_retirer=_Retirer(),
    )
    assert reaper_batch._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert len(reaper_batch._retire_nonempty_backoff) == 0

    # 3. Partial checked_out caches only confirmed non-empty u_checked, never unchecked u_aborted.
    probed: list[list[str]] = []
    partial_mode = [True]

    def _partial_batch(_s: str, by_dom, *, max_chunks=None, checked_out=None):  # noqa: ARG002
        uids_in = sorted(by_dom["request"])
        probed.append(uids_in)
        if partial_mode[0]:
            if checked_out is not None:
                checked_out.add(u_checked)
            return frozenset()
        if checked_out is not None:
            checked_out.update(uids_in)
        return frozenset({u_aborted})

    _partial_batch._supports_max_chunks = True  # type: ignore[attr-defined]
    _partial_batch._supports_checked_out = True  # type: ignore[attr-defined]
    _noop_single.batch = _partial_batch  # type: ignore[attr-defined]
    assert reaper_batch._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {}
    assert (sid, "request", "1", u_checked) in reaper_batch._retire_nonempty_backoff
    assert (sid, "request", "1", u_aborted) not in reaper_batch._retire_nonempty_backoff

    partial_mode[0] = False
    assert reaper_batch._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {"request": 1}
    assert probed == [[u_checked, u_aborted], [u_aborted]]
    assert retired == [u_aborted]

    # 4. Budget exhaustion on u_checked (empty) still caches confirmed non-empty u_aborted behind it.
    retired.clear()
    reaper_budget = PublicationReaper(
        control=control,
        visible_receipts=_no_receipts,
        zero_rows_checker=_noop_single,
        receipt_retirer=_Retirer(),
    )
    monkeypatch.setattr(publication_reaper, "_MAX_RETIRED_RECEIPTS_PER_SWEEP", 1)
    # Add two empty rows before n2 so budget=1 exhausts before the cursor loop reaches n2.
    u_empty_0 = publication_batch_uuid(sid, "request", "1", "b-e0")
    u_empty_1 = publication_batch_uuid(sid, "request", "1", "b-e1")
    u_nonempty_2 = publication_batch_uuid(sid, "request", "1", "b-n2")
    e0, e1, n2 = sorted([u_empty_0, u_empty_1, u_nonempty_2])
    rows[:] = [
        {"domain": "request", "generation": "1", "batch_id": e0, "latest_manifest_version": 1},
        {"domain": "request", "generation": "1", "batch_id": e1, "latest_manifest_version": 1},
        {"domain": "request", "generation": "1", "batch_id": n2, "latest_manifest_version": 1},
    ]
    control.retired_publication_batch_uuids.return_value = frozenset({e0, e1, n2})

    def _two_empty_one_nonempty(_s: str, by_dom, *, max_chunks=None, checked_out=None):  # noqa: ARG002
        uids_in = sorted(by_dom["request"])
        if checked_out is not None:
            checked_out.update(uids_in)
        return frozenset({e0, e1})

    _two_empty_one_nonempty._supports_max_chunks = True  # type: ignore[attr-defined]
    _two_empty_one_nonempty._supports_checked_out = True  # type: ignore[attr-defined]
    _noop_single.batch = _two_empty_one_nonempty  # type: ignore[attr-defined]
    assert reaper_budget._retire_ch_receipts(sid, newly_retired_zero_row=(), grace_seconds=300.0) == {"request": 1}
    assert (sid, "request", "1", n2) in reaper_budget._retire_nonempty_backoff
    assert (sid, "request", "1", e0) not in reaper_budget._retire_nonempty_backoff
    assert (sid, "request", "1", e1) not in reaper_budget._retire_nonempty_backoff


@pytest.mark.no_postgres
def test_r79_targeted_delete_invalidation_and_zero_rows_6h_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import UUID

    from backend.core.clickhouse.client import notify_batch_deleted

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    sid = "svc-r79-del"
    u_a = publication_batch_uuid(sid, "request", "1", "b-a")
    u_b = publication_batch_uuid(sid, "request", "1", "b-b")
    u_agg_a = publication_batch_uuid(sid, "request", "1", "b-a")
    assert u_a != u_b
    assert UUID(u_a)

    now = [100.0]
    monkeypatch.setattr(publication_reaper.time, "monotonic", lambda: now[0])
    present_ids: set[str] = {u_a, u_b}
    calls: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict | None = None, *, settings=None):  # noqa: ARG002
            calls.append(sql)
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": bid} for bid in present_ids if bid in raw_ids]

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client())
    reaper = PublicationReaper(
        control=MagicMock(),
        visible_receipts=_no_receipts,
        zero_rows_checker=checker,
        clock=lambda: now[0],
    )
    assert reaper._zero_rows_nonempty_backoff.maxsize == 32768
    assert reaper._retire_nonempty_backoff.maxsize == 32768

    # Prime both _zero_rows_nonempty_backoff and _retire_nonempty_backoff (plus another domain).
    candidates = [("b-a", "request", "1"), ("b-b", "request", "1")]
    versions = {("b-a", "request", "1"): ("t1", 1), ("b-b", "request", "1"): ("t1", 1)}
    empty, checked = reaper._zero_rows_for_batches(sid, candidates, batch_versions=versions)
    assert empty == set() and checked == {"b-a", "b-b"}
    assert len(calls) == 1
    reaper._retire_nonempty_backoff[(sid, "request", "1", u_a)] = (1, 0, now[0] + 21600.0)
    reaper._retire_nonempty_backoff[(sid, "request", "1", u_b)] = (1, 0, now[0] + 21600.0)
    reaper._zero_rows_nonempty_backoff[(sid, "request_aggregate", "1", u_agg_a)] = (("t1", 1), 0, now[0] + 21600.0)

    # Within 6h, both batches hit _zero_rows_nonempty_backoff without touching ClickHouse.
    calls.clear()
    now[0] = 100.0 + 21599.0
    empty2, checked2 = reaper._zero_rows_for_batches(sid, candidates, batch_versions=versions)
    assert empty2 == set() and checked2 == {"b-a", "b-b"}
    assert calls == []

    # Targeted delete for (request_facts, u_a) invalidates ONLY u_a; u_b and request_aggregate stay cached!
    present_ids.discard(u_a)
    notify_batch_deleted("request_facts", u_a)
    assert (sid, "request", "1", u_a) not in reaper._zero_rows_nonempty_backoff
    assert (sid, "request", "1", u_a) not in reaper._retire_nonempty_backoff
    assert (sid, "request", "1", u_b) in reaper._zero_rows_nonempty_backoff
    assert (sid, "request", "1", u_b) in reaper._retire_nonempty_backoff
    assert (sid, "request_aggregate", "1", u_agg_a) in reaper._zero_rows_nonempty_backoff

    empty3, checked3 = reaper._zero_rows_for_batches(sid, candidates, batch_versions=versions)
    assert empty3 == {"b-a"} and checked3 == {"b-a", "b-b"}
    assert len(calls) == 1

    # updated_at/manifest_version change invalidates u_b immediately without waiting 6h.
    calls.clear()
    present_ids.discard(u_b)
    versions_v2 = {("b-b", "request", "1"): ("t2", 2)}
    empty4, checked4 = reaper._zero_rows_for_batches(sid, [("b-b", "request", "1")], batch_versions=versions_v2)
    assert empty4 == {"b-b"} and checked4 == {"b-b"}
    assert len(calls) == 1

    # End-to-end ClickHouseClient.delete_batch_rows & delete_derived_batch_rows trigger targeted eviction
    # without bumping batch_delete_global_generation().
    from backend.core.clickhouse.client import ClickHouseClient, batch_delete_global_generation

    u_c = publication_batch_uuid(sid, "request", "1", "b-c")
    u_d = publication_batch_uuid(sid, "request", "1", "b-d")
    reaper._retire_nonempty_backoff[(sid, "request", "1", u_c)] = (
        1,
        batch_delete_global_generation(),
        now[0] + 21600.0,
    )
    reaper._retire_nonempty_backoff[(sid, "request", "1", u_d)] = (
        1,
        batch_delete_global_generation(),
        now[0] + 21600.0,
    )
    global_before = batch_delete_global_generation()
    stub_ch = ClickHouseClient.__new__(ClickHouseClient)
    stub_ch._delete_batch_from = lambda _target, _bid: None  # type: ignore[method-assign]
    stub_ch.execute = lambda _sql, _params=None: [{"found": 1}]  # type: ignore[method-assign]
    stub_ch.delete_batch_rows("request_facts", u_c)
    assert batch_delete_global_generation() == global_before
    assert (sid, "request", "1", u_c) not in reaper._retire_nonempty_backoff
    assert (sid, "request", "1", u_d) in reaper._retire_nonempty_backoff

    reaper._retire_nonempty_backoff[(sid, "request", "1", u_c)] = (1, global_before, now[0] + 21600.0)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "true")
    stub_ch.delete_derived_batch_rows("request_facts", u_c, service_id=sid)
    assert batch_delete_global_generation() == global_before
    assert (sid, "request", "1", u_c) not in reaper._retire_nonempty_backoff
    assert (sid, "request", "1", u_d) in reaper._retire_nonempty_backoff


@pytest.mark.no_postgres
def test_clickhouse_batch_has_no_rows_shared_present_store_fails_open_and_orders_clock(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from datetime import UTC, datetime

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    sid = "svc-r80-failopen"
    u_a = publication_batch_uuid(sid, "request", "1", "b-a")
    u_b = publication_batch_uuid(sid, "request", "1", "b-b")
    db_t1 = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    events: list[tuple[str, object]] = []

    class _FailingStore:
        def reaper_db_now(self) -> datetime:
            events.append(("db_now", None))
            raise RuntimeError("pg clock down")

        def reaper_nonempty_lookup(self, table_name: str, batch_uuids) -> set[str]:
            events.append(("lookup", (table_name, list(batch_uuids))))
            raise RuntimeError("pg lookup down")

        def mark_reaper_batches_present(self, table_name: str, batch_uuids, probe_started_at, ttl_s=21600.0) -> int:
            events.append(("mark", (table_name, list(batch_uuids), probe_started_at, ttl_s)))
            raise RuntimeError("pg write down")

        def mark_reaper_batch_deleted(self, table_names, batch_uuid, tombstone_ttl_s=3600.0) -> int:
            events.append(("delete", (list(table_names), batch_uuid, tombstone_ttl_s)))
            return 0

    class _Client:
        def execute(self, sql: str, params: dict | None = None, *, settings=None):  # noqa: ARG002
            events.append(("ch", sql))
            if "count() AS row_count" in sql:
                return [{"row_count": 3 if (params or {}).get("batch_id") == u_a else 0}]
            raw_ids = (params or {}).get("batch_ids", "")
            return [{"batch_id_str": u_a}] if u_a in raw_ids else []

    checker = publication_reaper.clickhouse_batch_has_no_rows(_Client(), shared_present_store=_FailingStore())
    with caplog.at_level("WARNING", logger=publication_reaper.logger.name):
        assert checker.batch(sid, {"request": {u_a, u_b}}) == frozenset({u_b})  # type: ignore[attr-defined]
        assert checker(sid, "request", u_a) is False
    assert any("lookup failed" in rec.message for rec in caplog.records)
    assert any("clock failed" in rec.message for rec in caplog.records)
    # Without a DB clock timestamp, mark_reaper_batches_present must never be called.
    assert not any(kind == "mark" for kind, _ in events)

    # When lookup and clock work, mark failure still fails open and preserves exact non-empty verdict.
    events.clear()
    caplog.clear()

    class _WriteFailStore(_FailingStore):
        def reaper_db_now(self) -> datetime:
            events.append(("db_now", None))
            return db_t1

        def reaper_nonempty_lookup(self, table_name: str, batch_uuids) -> set[str]:
            events.append(("lookup", (table_name, list(batch_uuids))))
            return set()

    checker_write_fail = publication_reaper.clickhouse_batch_has_no_rows(
        _Client(), shared_present_store=_WriteFailStore()
    )
    with caplog.at_level("WARNING", logger=publication_reaper.logger.name):
        assert checker_write_fail.batch(sid, {"request": {u_a, u_b}}) == frozenset({u_b})  # type: ignore[attr-defined]
    assert [kind for kind, _ in events] == ["lookup", "db_now", "ch", "mark"]
    assert events[3][1] == ("request_facts", [u_a], db_t1, 21600.0)
    assert any("write failed" in rec.message for rec in caplog.records)
