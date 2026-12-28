from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg_pool import ConnectionPool
from testcontainers.postgres import PostgresContainer

from backend.high_scale.postgres_control import control_plane as cp_mod
from backend.high_scale.postgres_control.control_plane import (
    ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX,
    CONSUMED_AUTHORIZATION_RETENTION_DAYS,
    DELETION_AUTHORIZATIONS_CONSUMED_INDEX,
    SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS,
    SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX,
    PostgresControlPlane,
)
from tests.gates import require_gate


@pytest.fixture(scope="module")
def disposable_postgres_dsn() -> Iterator[str]:
    require_gate("RUN_DISPOSABLE_POSTGRES_INTEGRATION")
    previous = os.environ.get("DOCKER_HOST"), os.environ.get("TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE")
    colima_socket = Path.home() / ".colima/default/docker.sock"
    if previous[0] is None and colima_socket.exists():
        os.environ["DOCKER_HOST"] = f"unix://{colima_socket}"
    if str(colima_socket) in os.environ.get("DOCKER_HOST", "") and previous[1] is None:
        os.environ["TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE"] = "/var/run/docker.sock"
    try:
        with PostgresContainer("postgres:16-alpine", driver="psycopg") as postgres:
            yield postgres.get_connection_url().replace("postgresql+psycopg://", "postgresql://", 1)
    finally:
        for name, value in zip(
            ("DOCKER_HOST", "TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE"),
            previous,
            strict=True,
        ):
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


@pytest.fixture(scope="module")
def control(disposable_postgres_dsn: str) -> Iterator[PostgresControlPlane]:
    pool = ConnectionPool(conninfo=disposable_postgres_dsn, min_size=1, max_size=2, timeout=30, open=False)
    try:
        pool.open(wait=True)
        instance = PostgresControlPlane(pool=pool, pool_timeout=30)
        instance.create_schema()
        yield instance
    finally:
        pool.close()


def _insert_manifest(
    conn: Any,
    manifest_id: str,
    service_id: str,
    *,
    state: str,
    created_at: datetime,
    expired_at: datetime | None = None,
) -> None:
    conn.execute(
        "INSERT INTO high_scale_archive_manifests ("
        "manifest_id, service_id, domain, source_key, source_checksum, source_size, "
        "artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
        "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
        "deletion_authorization_deadline, archive_epoch, owner_epoch, state, created_at, archive_expired_at"
        ") VALUES ("
        "%s, %s, 'request', %s, 'c', 1, %s, 'c', 1, 1, 1, 'd', 'v', 'v', "
        "%s, %s, %s, %s, 0, 1, %s, %s, %s"
        ")",
        (
            manifest_id,
            service_id,
            f"raw/{manifest_id}",
            f"s3://archive/{manifest_id}.parquet",
            created_at,
            created_at,
            created_at,
            created_at,
            state,
            created_at,
            expired_at,
        ),
    )


def _insert_source(
    conn: Any,
    object_id: str,
    service_id: str,
    object_key: str,
    *,
    size_bytes: int,
    discovered_at: datetime,
    updated_at: datetime,
    manifest_id: str | None = None,
    accepted_rows: int = 0,
    malformed_rows: int = 0,
    log_lines: int | None = None,
    status: str = "source_deleted",
) -> None:
    conn.execute(
        "INSERT INTO high_scale_source_objects ("
        "object_id, service_id, domain, object_key, checksum, size_bytes, status, "
        "archive_manifest_id, discovered_at, updated_at, accepted_rows, malformed_rows, log_lines"
        ") VALUES (%s, %s, 'request', %s, 'c', %s, %s, %s, %s, %s, %s, %s, %s)",
        (
            object_id,
            service_id,
            object_key,
            size_bytes,
            status,
            manifest_id,
            discovered_at,
            updated_at,
            accepted_rows,
            malformed_rows,
            log_lines,
        ),
    )


def _insert_auth(
    conn: Any,
    object_id: str,
    manifest_id: str,
    *,
    consumed_at: datetime | None,
) -> None:
    conn.execute(
        "INSERT INTO high_scale_deletion_authorizations ("
        "object_id, manifest_id, owner_epoch, consumed_at"
        ") VALUES (%s, %s, 1, %s)",
        (object_id, manifest_id, consumed_at),
    )


@pytest.mark.no_postgres
def test_source_deleted_prune_partial_indexes_registered_outside_schema_ddl() -> None:
    idx_map = dict(cp_mod._CONCURRENT_BILLING_INDEXES)
    expected = {
        SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX: (
            "high_scale_source_objects_source_deleted_prune_v2_idx",
            "ON high_scale_source_objects (service_id, domain, updated_at, object_id)",
            "INCLUDE (archive_manifest_id)",
            "WHERE status = 'source_deleted' AND discovered_at IS NOT NULL AND updated_at IS NOT NULL",
        ),
        ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX: (
            "high_scale_archive_manifests_not_source_deleted_idx",
            "ON high_scale_archive_manifests (manifest_id)",
            "WHERE state <> 'source_deleted'",
        ),
    }
    for const_name, fragments in expected.items():
        assert const_name == fragments[0]
        assert const_name in idx_map
        ddl = idx_map[const_name]
        assert ddl.startswith("CREATE INDEX CONCURRENTLY IF NOT EXISTS ")
        for frag in fragments[1:]:
            assert frag in ddl
        assert fragments[0] not in cp_mod.SCHEMA_DDL


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "fail_fragment",
    [
        "INSERT INTO high_scale_source_deleted_rollups",
        "AND so.status IN ('source_deleted', 'source_missing')",
    ],
)
def test_prune_commits_early_cleanups_in_separate_transactions_before_source_failure(
    fail_fragment: str,
) -> None:
    tx_log: list[dict[str, Any]] = []

    class _FakeCur:
        def __init__(self, *, rows: list[Any] | None = None, rowcount: int = 1) -> None:
            self._rows = rows or []
            self.rowcount = rowcount

        def fetchall(self) -> list[Any]:
            return self._rows

        def fetchone(self) -> tuple[int]:
            return (1,)

    class _FakeConn:
        def __init__(self, record: dict[str, Any]) -> None:
            self._record = record

        def execute(self, sql: str, params: Any = None) -> _FakeCur:
            self._record["sql"].append(sql)
            if fail_fragment in sql:
                raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")
            if sql.startswith("SELECT DISTINCT domain FROM high_scale_publication_manifests"):
                return _FakeCur(rows=[], rowcount=0)
            if "RETURNING GREATEST(" in sql:
                return _FakeCur(rows=[(datetime(2026, 11, 1, tzinfo=UTC),)], rowcount=1)
            return _FakeCur()

    class _FakeControl:
        def __init__(self) -> None:
            self._manifest_sources_pruned_before: dict[Any, Any] = {}

        @contextmanager
        def transaction(self) -> Iterator[_FakeConn]:
            record: dict[str, Any] = {"sql": [], "committed": False}
            tx_log.append(record)
            yield _FakeConn(record)
            record["committed"] = True

        prune_expired_ledger_rows = cp_mod.PostgresControlPlane.prune_expired_ledger_rows

    with pytest.raises(psycopg.errors.QueryCanceled, match="statement timeout"):
        _FakeControl().prune_expired_ledger_rows("svc-1", {"request": 30}, limit=50)

    failing_txs = [tx for tx in tx_log if not tx["committed"]]
    assert len(failing_txs) == 1
    assert any(fail_fragment in sql for sql in failing_txs[0]["sql"])

    committed_sql = [sql for tx in tx_log if tx["committed"] for sql in tx["sql"]]
    assert any(
        "DELETE FROM high_scale_deletion_authorizations target" in sql and "da.consumed_at IS NOT NULL" in sql
        for sql in committed_sql
    )
    assert any("am.state = 'source_deleted' AND am.sources_json IS NOT NULL" in sql for sql in committed_sql)
    assert any("DELETE FROM high_scale_archive_manifests target" in sql for sql in committed_sql)
    assert any("DELETE FROM high_scale_source_deleted_rollups target" in sql for sql in committed_sql)
    assert any("DELETE FROM high_scale_publication_manifests target" in sql for sql in committed_sql)
    if fail_fragment == "INSERT INTO high_scale_source_deleted_rollups":
        assert any("AND so.status IN ('source_deleted', 'source_missing')" in sql for sql in committed_sql)

    for tx in tx_log:
        assert any("SET LOCAL lock_timeout = '5s'" in sql for sql in tx["sql"])
        assert any("SET LOCAL statement_timeout = '30s'" in sql for sql in tx["sql"])


@pytest.mark.no_postgres
@pytest.mark.postgres_integration
def test_real_postgres_prune_indexes_built_valid(control: PostgresControlPlane) -> None:
    expected = (
        DELETION_AUTHORIZATIONS_CONSUMED_INDEX,
        SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX,
        ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX,
    )
    with control.transaction(read_only=True) as conn:
        rows = conn.execute(
            "SELECT c.relname, i.indisvalid "
            "FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            "WHERE c.relname = ANY(%s)",
            (list(expected),),
        ).fetchall()
    validity = {str(name): bool(is_valid) for name, is_valid in rows}
    assert validity == {name: True for name in expected}


@pytest.mark.no_postgres
@pytest.mark.postgres_integration
def test_real_postgres_deletion_authorizations_commit_when_source_deleted_times_out(
    control: PostgresControlPlane,
) -> None:
    sid = f"svc-prune-timeout-{uuid4()}"
    now = datetime.now(UTC).replace(microsecond=0)
    old_disc = now - timedelta(days=SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS + 5, seconds=10)
    old_upd = now - timedelta(days=SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS + 4, seconds=20)
    m_done = f"{sid}:m-done"
    m_exp = f"{sid}:m-exp"
    o_consumed = f"{sid}:consumed"
    o_rollup = f"{sid}:rollup"
    pub_id = f"{sid}:pub-old"

    with control.transaction() as conn:
        _insert_manifest(conn, m_done, sid, state="source_deleted", created_at=old_disc)
        _insert_manifest(
            conn,
            m_exp,
            sid,
            state="source_deleted",
            created_at=now - timedelta(days=70),
            expired_at=now - timedelta(days=40),
        )
        _insert_source(
            conn,
            o_consumed,
            sid,
            f"{sid}/consumed",
            size_bytes=100,
            discovered_at=old_disc,
            updated_at=old_upd,
            manifest_id=m_done,
        )
        _insert_auth(
            conn, o_consumed, m_done, consumed_at=now - timedelta(days=CONSUMED_AUTHORIZATION_RETENTION_DAYS + 2)
        )
        _insert_source(
            conn,
            o_rollup,
            sid,
            f"{sid}/rollup",
            size_bytes=200,
            discovered_at=old_disc,
            updated_at=old_upd,
            manifest_id=m_done,
        )
        conn.execute(
            "INSERT INTO high_scale_publication_manifests ("
            "batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, status, updated_at"
            ") VALUES (%s, %s, 'request', '1', 'sha256:x', 1, 1, 'visible', %s)",
            (pub_id, sid, now - timedelta(days=40)),
        )

    orig_tx = control.transaction

    class _TimeoutConn:
        def __init__(self, inner: Any) -> None:
            self._inner = inner

        def execute(self, sql: str, params: Any = None) -> Any:
            if "INSERT INTO high_scale_source_deleted_rollups" in sql:
                raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")
            if params is None:
                return self._inner.execute(sql)
            return self._inner.execute(sql, params)

    @contextmanager
    def _timeout_tx(*, read_only: bool = False) -> Iterator[Any]:
        with orig_tx(read_only=read_only) as conn:
            yield _TimeoutConn(conn)

    control.transaction = _timeout_tx  # type: ignore[method-assign]
    try:
        with pytest.raises(psycopg.errors.QueryCanceled, match="statement timeout"):
            control.prune_expired_ledger_rows(sid, {"request": 10}, limit=100)
    finally:
        control.transaction = orig_tx  # type: ignore[method-assign]

    with control.transaction(read_only=True) as conn:
        auth_count = conn.execute(
            "SELECT COUNT(*) FROM high_scale_deletion_authorizations WHERE object_id = %s",
            (o_consumed,),
        ).fetchone()[0]
        exp_manifest_count = conn.execute(
            "SELECT COUNT(*) FROM high_scale_archive_manifests WHERE manifest_id = %s",
            (m_exp,),
        ).fetchone()[0]
        horizon = conn.execute(
            "SELECT billed_through FROM high_scale_billing_prune_horizons WHERE service_id = %s",
            (sid,),
        ).fetchone()
        pub_count = conn.execute(
            "SELECT COUNT(*) FROM high_scale_publication_manifests WHERE batch_id = %s",
            (pub_id,),
        ).fetchone()[0]
        source_ids = {
            row[0]
            for row in conn.execute(
                "SELECT object_id FROM high_scale_source_objects WHERE service_id = %s",
                (sid,),
            ).fetchall()
        }
        rollup_count = conn.execute(
            "SELECT COUNT(*) FROM high_scale_source_deleted_rollups WHERE service_id = %s",
            (sid,),
        ).fetchone()[0]

    assert auth_count == 0
    assert exp_manifest_count == 0
    assert horizon is not None
    assert pub_count == 0
    assert source_ids == {o_consumed, o_rollup}
    assert rollup_count == 0


@pytest.mark.no_postgres
@pytest.mark.postgres_integration
def test_real_postgres_source_deleted_rollup_preserves_fences_and_rolls_up_eligible_rows(
    control: PostgresControlPlane,
) -> None:
    sid = f"svc-prune-rollup-{uuid4()}"
    base_min = (datetime.now(UTC) - timedelta(days=SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS + 5)).replace(
        second=0, microsecond=0
    )
    disc_min = base_min
    del_min = base_min + timedelta(hours=1)
    disc_a = disc_min + timedelta(seconds=15)
    del_a = del_min + timedelta(seconds=42)
    disc_b = disc_min + timedelta(seconds=30)
    del_b = del_min + timedelta(seconds=10)
    recent_time = datetime.now(UTC).replace(microsecond=0) - timedelta(days=2)

    m_done = f"{sid}:m-done"
    m_live = f"{sid}:m-live"
    o_elig_a = f"{sid}:elig-a"
    o_elig_b = f"{sid}:elig-b"
    o_active_auth = f"{sid}:active-auth"
    o_recent_auth = f"{sid}:recent-auth"
    o_live_manifest = f"{sid}:live-manifest"
    o_too_young = f"{sid}:too-young"

    with control.transaction() as conn:
        _insert_manifest(conn, m_done, sid, state="source_deleted", created_at=disc_min)
        _insert_manifest(conn, m_live, sid, state="manifest_committed", created_at=disc_min)
        _insert_source(
            conn,
            o_elig_a,
            sid,
            f"{sid}/elig-a",
            size_bytes=100,
            discovered_at=disc_a,
            updated_at=del_a,
            manifest_id=m_done,
            accepted_rows=4,
            malformed_rows=1,
            log_lines=7,
        )
        _insert_source(
            conn,
            o_elig_b,
            sid,
            f"{sid}/elig-b",
            size_bytes=200,
            discovered_at=disc_b,
            updated_at=del_b,
            manifest_id=None,
            accepted_rows=3,
            malformed_rows=2,
            log_lines=None,
        )
        _insert_source(
            conn,
            o_active_auth,
            sid,
            f"{sid}/active-auth",
            size_bytes=50,
            discovered_at=disc_a,
            updated_at=del_a,
            manifest_id=m_done,
        )
        _insert_auth(conn, o_active_auth, m_done, consumed_at=None)
        _insert_source(
            conn,
            o_recent_auth,
            sid,
            f"{sid}/recent-auth",
            size_bytes=50,
            discovered_at=disc_a,
            updated_at=del_a,
            manifest_id=m_done,
        )
        _insert_auth(conn, o_recent_auth, m_done, consumed_at=datetime.now(UTC) - timedelta(hours=2))
        _insert_source(
            conn,
            o_live_manifest,
            sid,
            f"{sid}/live-manifest",
            size_bytes=50,
            discovered_at=disc_a,
            updated_at=del_a,
            manifest_id=m_live,
        )
        _insert_source(
            conn,
            o_too_young,
            sid,
            f"{sid}/too-young",
            size_bytes=50,
            discovered_at=recent_time,
            updated_at=recent_time,
            manifest_id=m_done,
        )

    counts = control.prune_expired_ledger_rows(sid, {"request": 30}, limit=100)
    assert counts["deletion_authorizations"] == 0
    assert counts["source_objects"] == 0
    assert counts["source_deleted_rolled_up"] == 2

    with control.transaction(read_only=True) as conn:
        remaining_ids = {
            row[0]
            for row in conn.execute(
                "SELECT object_id FROM high_scale_source_objects WHERE service_id = %s",
                (sid,),
            ).fetchall()
        }
        rollup = conn.execute(
            "SELECT domain, discovered_minute, deleted_minute, object_count, size_bytes, "
            "discovered_offset_sum, deleted_offset_sum, log_lines "
            "FROM high_scale_source_deleted_rollups WHERE service_id = %s",
            (sid,),
        ).fetchone()
        horizon = conn.execute(
            "SELECT billed_through FROM high_scale_billing_prune_horizons WHERE service_id = %s",
            (sid,),
        ).fetchone()

    assert remaining_ids == {o_active_auth, o_recent_auth, o_live_manifest, o_too_young}
    assert rollup is not None
    assert rollup[0] == "request"
    assert rollup[1] == disc_min
    assert rollup[2] == del_min
    assert rollup[3] == 2
    assert rollup[4] == 300
    assert rollup[5] == pytest.approx(100 * 15.0 + 200 * 30.0)
    assert rollup[6] == pytest.approx(100 * 42.0 + 200 * 10.0)
    assert rollup[7] == 12
    assert horizon is None
