"""The ledger statements that run all day must read rows in proportion to the work left, not to the ledger's size."""

from __future__ import annotations

import itertools
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from psycopg.sql import SQL, Literal

from backend.high_scale import worker
from backend.high_scale.ingest_controller import PageRun
from backend.high_scale.postgres_control import PostgresControlPlane
from backend.high_scale.postgres_control import control_plane as cp_mod
from backend.high_scale.worker import HighScaleWorkerLoop

SOURCES = "high_scale_source_objects"
MANIFESTS = "high_scale_archive_manifests"
PUBLICATIONS = "high_scale_publication_manifests"
SETTLED_SOURCES = 12_000
QUEUED_SOURCES = 3_000
SETTLED_MANIFESTS = 4_000
SETTLED_PUBLICATIONS = 4_000
# Long keys make the queue's own indexes a level deeper than a shorter one the planner could read all of it through.
QUEUED_KEY = "raw/" + "q" * 400


def _record_scans(plan: dict[str, Any], reads: Counter[str], pages: Counter[str], indexes: dict[str, set[str]]) -> None:
    if relation := plan.get("Relation Name"):
        rows = (
            plan["Actual Rows"] + plan.get("Rows Removed by Filter", 0) + plan.get("Rows Removed by Index Recheck", 0)
        )
        reads[relation] += int(rows * plan["Actual Loops"])
        # Entries an index scan passes without returning show up only here.
        pages[relation] = max(pages[relation], plan["Shared Hit Blocks"] + plan["Shared Read Blocks"])
        indexes[relation].add(plan.get("Index Name", plan["Node Type"]))
    for child in plan.get("Plans", ()):
        _record_scans(child, reads, pages, indexes)


class _MeasuredConnection:
    """Run each statement, after counting the rows PostgreSQL reads from each table to answer it.

    They are counted twice: planned for these values, and as cached for any values once a statement has been repeated.
    """

    def __init__(self, connection: Any, reads: Counter[str], pages: Counter[str], indexes: dict[str, set[str]]) -> None:
        self._connection = connection
        self._measures = (reads, pages, indexes)

    def execute(self, sql: str, params: Any = None) -> Any:
        if params and sql.startswith(("SELECT", "WITH")) and "FROM high_scale_" in sql:
            count = itertools.count(1)
            prepared = re.sub("%s", lambda _: f"${next(count)}", sql).replace("%%", "%")
            values = SQL(", ").join(map(Literal, params))
            explain = SQL("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE measured ({})").format(values)
            for mode in ("force_custom_plan", "force_generic_plan"):
                with self._connection.transaction(force_rollback=True):
                    self._connection.execute(f"SET LOCAL plan_cache_mode={mode}")
                    self._connection.execute(f"PREPARE measured AS {prepared}")
                    (plan,) = self._connection.execute(explain).fetchone()
                    self._connection.execute("DEALLOCATE measured")
                _record_scans(plan[0]["Plan"], *self._measures)
        return self._connection.execute(sql, params)


class _MeasuredControlPlane(PostgresControlPlane):
    def __init__(self) -> None:
        super().__init__()
        self.reads: Counter[str] = Counter()
        self.pages: Counter[str] = Counter()
        self.indexes: dict[str, set[str]] = defaultdict(set)
        self.wrote = False

    @contextmanager
    def transaction(self, *, read_only: bool = False) -> Iterator[Any]:
        with super().transaction(read_only=read_only) as connection:
            yield _MeasuredConnection(connection, self.reads, self.pages, self.indexes)
            (written_by,) = connection.execute("SELECT pg_current_xact_id_if_assigned()").fetchone()
            self.wrote = written_by is not None


# A queue that has just built up is missing from the statistics until the next automatic ANALYZE.
_whatever_the_statistics = pytest.mark.parametrize("ledger", ["current", "before the queue"], indirect=True)


@pytest.fixture
def ledger(_pg_worker_schema: Any, request: pytest.FixtureRequest) -> Iterator[tuple[_MeasuredControlPlane, str]]:
    """A long settled history of two log types, then a queue of one of them that a scan would meet last."""
    control = _MeasuredControlPlane()
    control.create_schema()
    sid = f"svc-{uuid4().hex[:8]}"
    control.initialize_owner(sid, owner="high_scale", source_cursor="__initial__")
    with control.pool.connection() as connection:
        connection.execute(
            f"INSERT INTO {MANIFESTS} (manifest_id, service_id, domain, source_key, source_checksum, source_size, "
            "artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, schema_version, "
            "transform_version, coverage_start, coverage_end, retention_deadline, deletion_authorization_deadline, "
            "archive_epoch, owner_epoch, state, sources_json, created_at, updated_at) "
            "SELECT %(sid)s || '-m' || i, %(sid)s, 'request', 'raw/' || i, 'c', 1, 'uri', 'c', 1, 1, 1, 'd', 'v1', "
            "'v1', at, at, at, at, 1, 1, 'source_deleted', '[]', at, at "
            "FROM (SELECT i, now() - interval '9 days' + i * interval '1 minute' AS at "
            "FROM generate_series(1, %(count)s) i) rows",
            {"sid": sid, "count": SETTLED_MANIFESTS},
        )
        connection.execute(
            f"INSERT INTO {SOURCES} (object_id, service_id, domain, object_key, checksum, size_bytes, status, "
            "discovered_at, updated_at) "
            "SELECT %(sid)s || '-s' || i, %(sid)s, CASE WHEN i %% 4 = 0 THEN 'rum_resources' ELSE 'request' END, "
            "'raw/' || i, 'c', 1, 'source_deleted', at, at "
            "FROM (SELECT i, now() - interval '9 days' + i * interval '10 seconds' AS at "
            "FROM generate_series(1, %(count)s) i) rows",
            {"sid": sid, "count": SETTLED_SOURCES},
        )
        connection.execute(
            f"INSERT INTO {PUBLICATIONS} (batch_id, service_id, domain, generation, batch_digest, expected_rows, "
            "status, updated_at) SELECT %(sid)s || '-p' || i, %(sid)s, 'd' || i %% 15, '1', 'c', 1, 'visible', "
            "now() - interval '9 days' + i * interval '1 minute' FROM generate_series(1, %(count)s) i",
            {"sid": sid, "count": SETTLED_PUBLICATIONS},
        )
        connection.execute(f"VACUUM (ANALYZE) {SOURCES}, {MANIFESTS}, {PUBLICATIONS}")
        connection.execute(
            f"INSERT INTO {SOURCES} (object_id, service_id, domain, object_key, checksum, size_bytes, status, "
            "discovered_at, updated_at) "
            "SELECT %(sid)s || '-q' || i, %(sid)s, 'request', %(key)s || lpad(i::text, 5, '0'), 'c', 1, "
            "'discovered', at, at FROM (SELECT i, now() - interval '2 hours' + i * interval '1 second' AS at "
            "FROM generate_series(1, %(count)s) i) rows",
            {"sid": sid, "key": QUEUED_KEY, "count": QUEUED_SOURCES},
        )
    if getattr(request, "param", "current") == "current":
        _analyze(control)
    for measure in (control.reads, control.pages, control.indexes):
        measure.clear()
    yield control, sid
    with control.pool.connection() as connection:
        for table in (
            MANIFESTS,
            SOURCES,
            PUBLICATIONS,
            "high_scale_settled_watermarks",
            "high_scale_source_cursors",
            "high_scale_partition_cursors",
            "high_scale_ownership",
        ):
            connection.execute(f"DELETE FROM {table} WHERE service_id=%s", (sid,))
    _analyze(control)


def _analyze(control: PostgresControlPlane) -> None:
    with control.pool.connection() as connection:
        connection.execute(f"ANALYZE {SOURCES}, {MANIFESTS}, {PUBLICATIONS}")


def _sql(control: PostgresControlPlane, sql: str, params: Any) -> None:
    with control.pool.connection() as connection:
        connection.execute(sql, params)


def _add_pending_publication(control: PostgresControlPlane, sid: str, domain: str, keys: list[str] | None) -> None:
    _sql(
        control,
        f"INSERT INTO {PUBLICATIONS} (batch_id, service_id, domain, generation, batch_digest, expected_rows, status, "
        "source_keys_json) VALUES (%s, %s, %s, '1', 'c', 1, 'pending', %s)",
        (f"{sid}-{uuid4().hex}", sid, domain, None if keys is None else json.dumps(keys)),
    )


@_whatever_the_statistics
def test_checking_for_queued_sources_reads_only_the_queue(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger
    coordinator: Any = object()
    loop = HighScaleWorkerLoop(coordinators=((sid, coordinator),), domains=("request",), control_plane=control)

    def queued(*domains: str) -> bool:
        return loop._has_queued_discovered_rows(
            tuple(worker.WorkerPageResult(sid, domain, PageRun(None, None, 0, 0, 0, 0)) for domain in domains)
        )

    assert queued("request") is True
    assert queued("rum_vitals") is False
    assert queued("rum_resources") is False
    assert queued("rum_vitals", "request") is True
    assert control.reads[SOURCES] <= 10, control.indexes[SOURCES]


@pytest.mark.parametrize("partition_id", ["default", "p1"])
def test_refusing_a_listing_slot_writes_nothing(ledger: tuple[_MeasuredControlPlane, str], partition_id: str) -> None:
    control, sid = ledger

    def take(interval: float) -> tuple[str, datetime] | None:
        return control.acquire_discovery_page(sid, "slots", partition_id=partition_id, min_interval_seconds=interval)

    first = take(60.0)
    assert first is not None and first[0] == cp_mod.INITIAL_SOURCE_CURSOR
    assert control.wrote
    assert take(60.0) is None
    assert not control.wrote
    assert take(1e-6) == first
    assert control.wrote


@_whatever_the_statistics
def test_expired_claims_reads_one_page_of_a_long_queue_oldest_first(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger
    keys = [f"{QUEUED_KEY}{n:05d}" for n in range(13)]
    _sql(
        control,
        f"UPDATE {SOURCES} SET status='claimed', owner='w', lease_until=discovered_at + interval '10 seconds' "
        "WHERE service_id=%s AND object_key = ANY(%s)",
        (sid, keys[1:3]),
    )
    _sql(
        control,
        f"UPDATE {SOURCES} SET status='claimed', owner='w', lease_until=now() + interval '1 hour' "
        "WHERE service_id=%s AND object_key=%s",
        (sid, keys[3]),
    )
    _sql(control, f"UPDATE {SOURCES} SET updated_at=now() WHERE service_id=%s AND object_key=%s", (sid, keys[4]))

    expired = [source.object_key for source in control.expired_claims(sid, "request", limit=10)]

    # The first two rank by the lease they lost, ten seconds after discovery; the next two are not due.
    assert expired == [keys[n] for n in (5, 6, 7, 8, 9, 10, 1, 11, 2, 12)]
    assert control.reads[SOURCES] <= 80, control.indexes[SOURCES]


@_whatever_the_statistics
def test_settling_a_drained_queue_reads_none_of_the_history(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger
    settle: dict[str, Any] = {
        "settled_through": datetime.now(UTC),
        "source_cursor": "raw/q99999",
        "expected_owner": "high_scale",
        "expected_owner_epoch": control.owner(sid).owner_epoch,
    }
    assert control.advance_settled_watermark(sid, "request", **settle) is None
    assert control.advance_settled_watermark(sid, "rum_vitals", **settle) is not None
    assert control.advance_settled_watermark(sid, "rum_resources", **settle) is not None

    # The statistics still describe the queue, as they do until the next automatic ANALYZE.
    _sql(control, f"UPDATE {SOURCES} SET status='source_deleted' WHERE service_id=%s AND status='discovered'", (sid,))
    assert control.advance_settled_watermark(sid, "request", **settle) is not None
    assert control.reads[SOURCES] <= 10, control.indexes[SOURCES]

    for status in ("discovered", "claimed", "appended", "archived"):
        _sql(control, f"UPDATE {SOURCES} SET status=%s WHERE service_id=%s AND object_key='raw/9'", (status, sid))
        assert control.advance_settled_watermark(sid, "request", **settle) is None
    for status in ("acknowledged", "source_missing"):
        _sql(control, f"UPDATE {SOURCES} SET status=%s WHERE service_id=%s AND object_key='raw/9'", (status, sid))
        assert control.advance_settled_watermark(sid, "request", **settle) is not None


@_whatever_the_statistics
def test_settled_before_reads_one_source_of_each_kind(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger
    now = datetime.now(UTC)
    before_queue = now - timedelta(hours=3)

    assert control.has_settled_durable_sources_before(sid, "request", cutoff=before_queue) is True
    assert control.has_settled_durable_sources_before(sid, "request", cutoff=now) is False
    assert control.has_settled_durable_sources_before(sid, ("rum_vitals", "request"), cutoff=before_queue) is True
    assert control.has_settled_durable_sources_before(sid, ("rum_vitals", "rum_errors"), cutoff=before_queue) is False
    assert control.has_settled_durable_sources_before(sid, "rum_resources", cutoff=now) is True
    assert control.reads[SOURCES] <= 20, control.indexes[SOURCES]
    assert control.pages[SOURCES] <= 6, control.indexes[SOURCES]


@pytest.mark.parametrize(
    ("status", "leased", "durable", "unfinished"),
    [
        ("discovered", False, False, True),
        ("discovered", True, False, True),
        ("claimed", True, False, True),
        ("archived", False, False, True),
        ("appended", False, True, False),
        ("acknowledged", False, True, False),
        ("source_deleted", False, True, False),
        ("source_missing", False, False, False),
    ],
)
def test_settled_before_weighs_each_status(
    ledger: tuple[_MeasuredControlPlane, str], status: str, leased: bool, durable: bool, unfinished: bool
) -> None:
    control, sid = ledger
    _sql(
        control,
        f"INSERT INTO {SOURCES} (object_id, service_id, domain, object_key, checksum, size_bytes, status, "
        "discovered_at, lease_until) VALUES (%s, %s, 'rum_vitals', 'raw/rum/1', 'c', 1, %s, "
        "now() - interval '1 hour', CASE WHEN %s THEN now() END)",
        (f"{sid}-rum", sid, status, leased),
    )
    now = datetime.now(UTC)

    assert control.has_settled_durable_sources_before(sid, "rum_vitals", cutoff=now) is durable
    # Beside a durable source of another log type, only unfinished work found by the cutoff holds it back.
    _sql(control, f"UPDATE {SOURCES} SET domain='rum_errors' WHERE service_id=%s AND object_key='raw/9'", (sid,))
    both = ("rum_vitals", "rum_errors")
    assert control.has_settled_durable_sources_before(sid, both, cutoff=now) is not unfinished
    assert control.has_settled_durable_sources_before(sid, both, cutoff=now - timedelta(hours=2)) is True


def test_pruning_manifest_sources_does_not_revisit_cleared_manifests(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger
    _sql(
        control,
        "INSERT INTO high_scale_archive_manifest_sources (manifest_id, source_key, source_checksum, source_size, "
        f"row_start, row_count, deletion_deadline) SELECT manifest_id, source_key, 'c', 1, 0, 1, now() FROM {MANIFESTS} "
        "WHERE service_id=%s AND source_key IN ('raw/10', 'raw/20')",
        (sid,),
    )
    # Archives still in use keep their rows.
    _sql(
        control,
        f"WITH kept AS (UPDATE {MANIFESTS} SET state='manifest_committed' "
        "WHERE service_id=%s AND substr(source_key, 5)::int > %s RETURNING manifest_id) "
        "INSERT INTO high_scale_archive_manifest_sources (manifest_id, source_key, source_checksum, source_size, "
        "row_start, row_count, deletion_deadline) SELECT manifest_id, 'kept/' || i, 'c', 1, 0, 1, now() "
        "FROM kept, generate_series(1, 3) i",
        (sid, SETTLED_MANIFESTS // 2),
    )
    _sql(control, "ANALYZE high_scale_archive_manifest_sources", ())

    def prune() -> int:
        control.reads.clear()
        return control.prune_expired_ledger_rows(sid, {"request": 30})["archive_manifest_sources"]

    with control.pool.connection() as other_sweep, other_sweep.transaction():
        other_sweep.execute(
            "SELECT 1 FROM high_scale_archive_manifest_sources WHERE manifest_id=%s FOR UPDATE", (f"{sid}-m10",)
        )
        assert prune() == 1
    assert prune() == 1
    assert prune() == 0
    assert control.reads[MANIFESTS] <= 10, control.indexes[MANIFESTS]


def test_manifest_domains_reads_only_manifests_pending_publications_can_name(
    ledger: tuple[_MeasuredControlPlane, str],
) -> None:
    control, sid = ledger
    assert control.archive_manifest_domains_for_service(sid) == []
    _add_pending_publication(control, sid, "assets", ["raw/7", "raw/8"])
    _add_pending_publication(control, sid, "network", ["raw/3000", "raw/unknown"])

    named = control.archive_manifest_domains_for_service(sid)

    assert sorted(named) == [(f"{sid}-m3000", "request"), (f"{sid}-m7", "request"), (f"{sid}-m8", "request")]
    assert control.reads[MANIFESTS] <= 20, control.indexes[MANIFESTS]
    # A publication recorded without its sources could belong to any manifest.
    _add_pending_publication(control, sid, "request", None)
    assert len(control.archive_manifest_domains_for_service(sid)) == SETTLED_MANIFESTS


def test_pending_publications_are_found_without_reading_settled_ones(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger
    _add_pending_publication(control, sid, "network", ["raw/2"])
    _add_pending_publication(control, sid, "assets", ["raw/1"])

    assert control.pending_publication_domains(sid) == ("assets", "network")
    assert [row["domain"] for row in control.pending_publication_manifests(sid)] == ["network", "assets"]
    # The rows read were always few; finding them walked the index entries of every settled publication.
    assert control.indexes[PUBLICATIONS] == {"high_scale_publication_manifests_pending_idx"}


def test_expiring_retained_archives_reads_one_page(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, sid = ledger

    def expirable(*, include_retained_sources: bool) -> list[str]:
        manifests = control.expirable_archive_manifests(
            sid, {"request": 7}, limit=5, include_retained_sources=include_retained_sources
        )
        return [manifest.manifest_id for manifest in manifests]

    _sql(control, f"UPDATE {MANIFESTS} SET state='manifest_committed' WHERE manifest_id=%s", (f"{sid}-m2",))
    assert expirable(include_retained_sources=True) == [f"{sid}-m{n}" for n in (1, 2, 3, 4, 5)]
    assert expirable(include_retained_sources=False) == [f"{sid}-m{n}" for n in (1, 3, 4, 5, 6)]
    assert control.reads[MANIFESTS] <= 30, control.indexes[MANIFESTS]


def test_boot_drops_indexes_whose_columns_another_index_leads_with(ledger: tuple[_MeasuredControlPlane, str]) -> None:
    control, _sid = ledger
    for name, columns in (
        ("high_scale_source_objects_discovered_idx", f"{SOURCES} (service_id, discovered_at)"),
        ("high_scale_archive_manifests_domain_expiry_idx", f"{MANIFESTS} (service_id, domain, coverage_end)"),
    ):
        _sql(control, f"CREATE INDEX IF NOT EXISTS {name} ON {columns}", ())

    control.create_schema()

    with control.pool.connection() as connection:
        built = {
            row[0]
            for row in connection.execute(
                "SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
                "WHERE i.indisvalid AND i.indrelid = ANY(%s::regclass[])",
                ([SOURCES, MANIFESTS, PUBLICATIONS],),
            )
        }
    assert not built & {"high_scale_source_objects_discovered_idx", "high_scale_archive_manifests_domain_expiry_idx"}
    assert built >= {
        cp_mod.SOURCE_OBJECTS_QUEUE_INDEX,
        cp_mod.SOURCE_OBJECTS_QUEUE_AGE_INDEX,
        cp_mod.PUBLICATION_MANIFESTS_PENDING_INDEX,
        cp_mod.ARCHIVE_MANIFESTS_EXPIRY_INDEX,
    }
