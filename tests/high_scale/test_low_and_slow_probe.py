"""Unit and chDB parity tests for ``request_facts_v2.url_is_probe`` probe prefiltering."""

from __future__ import annotations

import json
import re
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE
from backend.core.clickhouse.params import _date_value
from backend.core.clickhouse.rowbinary import encode_rowbinary
from backend.high_scale import request_facts_v2_migration as mig
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.insights import sql_queries as sq
from backend.repositories.insights.shaping import NEW_PROBES, PROBE_REGEX

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-probe"
_B_VIS = "11111111-1111-4111-8111-111111111111"
_B_HIDDEN = "22222222-2222-4222-8222-222222222222"


class _ChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
        raw = str(self._db.query(sql, "JSON", params=bound)).strip()
        return [] if not raw else json.loads(raw)["data"]


def _exec_ddl_text(db: Any, text: str) -> None:
    ddl = prepare_schema_sql(text, replicated=False)
    for stmt in ddl.split(";"):
        cleaned = "\n".join(line for line in stmt.splitlines() if not line.lstrip().startswith("--")).strip()
        if cleaned:
            db.query(cleaned)


@contextmanager
def _isolated_chdb(*, drop_url_is_probe: bool = False) -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"url_probe_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            _exec_ddl_text(db, (_SQL_ROOT / "publication_schema.sql").read_text("utf-8"))
            v2_sql = (_SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8")
            if drop_url_is_probe:
                v2_sql, proj_removed = re.subn(
                    r",\n\s*PROJECTION proj_probes\s*\(.*?\n\s*\)",
                    "",
                    v2_sql,
                    count=1,
                    flags=re.DOTALL,
                )
                assert proj_removed == 1
                lines = [
                    line
                    for line in v2_sql.splitlines()
                    if not line.lstrip().startswith(("url_is_probe ", "INDEX idx_url_is_probe "))
                ]
                assert len(lines) == len(v2_sql.splitlines()) - 2
                v2_sql = "\n".join(lines)
            _exec_ddl_text(db, v2_sql)
            yield db
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def _sql_str(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _insert_v2_rows(db: Any, rows: list[dict[str, Any]], *, include_url_is_probe: bool = True) -> None:
    col_names = (
        "service_id",
        "event_id",
        "event_timestamp",
        "ingest_timestamp",
        "batch_id",
        "country",
        "client_ip",
        "url",
        *(("url_is_probe",) if include_url_is_probe else ()),
        "_cf_status",
    )
    cols = ", ".join(f"`{col}`" if col.startswith("_cf_") else col for col in col_names)
    values_sql: list[str] = []
    for row in rows:
        ip_expr = "NULL" if row["client_ip"] is None else f"toIPv6OrNull({_sql_str(row['client_ip'])})"
        probe_sql = f"{mig.is_url_probe(row['url'])}, " if include_url_is_probe else ""
        values_sql.append(
            "("
            f"{_sql_str(_SVC)}, "
            f"toUUID({_sql_str(str(uuid4()))}), "
            f"toDateTime64({_sql_str(row['ts'])}, 3, 'UTC'), "
            f"toDateTime64({_sql_str(row['ts'])}, 3, 'UTC'), "
            f"toUUID({_sql_str(row['batch_id'])}), "
            "'US', "
            f"{ip_expr}, "
            f"{_sql_str(row['url'])}, "
            f"{probe_sql}"
            f"{row.get('status', 200)}"
            ")"
        )
    db.query(f"INSERT INTO {REQUEST_FACTS_V2_TABLE} ({cols}) VALUES " + ", ".join(values_sql))


def _insert_publications(db: Any, ts: str) -> None:
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{_B_VIS}', '{_SVC}', 'request', 'g1', 'd1', 1, 1, 1, 'visible', 1, toDateTime64('{ts}', 3, 'UTC')), "
        f"('{_B_HIDDEN}', '{_SVC}', 'request', 'g1', 'd2', 1, 0, 0, 'pending', 1, toDateTime64('{ts}', 3, 'UTC'))"
    )


def _norm_rows(rows: list[dict[str, Any]]) -> list[tuple[tuple[str, Any], ...]]:
    return sorted(tuple(sorted(row.items())) for row in rows)


def _extract_probe_needles(expr_sql: str) -> list[str]:
    match = re.search(r"multiSearchAnyCaseInsensitive\(\s*url\s*,\s*\[(.*?)\]\s*\)", expr_sql, re.DOTALL)
    assert match is not None, f"needle list not found in: {expr_sql}"
    needles: list[str] = []
    for token in match.group(1).split(","):
        stripped = token.strip()
        assert stripped.startswith("'") and stripped.endswith("'"), f"unexpected literal: {stripped!r}"
        needles.append(stripped[1:-1].replace("\\'", "'").replace("\\\\", "\\"))
    return needles


def test_schema_and_migration_probe_needles_match_new_probes() -> None:
    v2_sql = (_SQL_ROOT / "request_facts_v2_schema.sql").read_text("utf-8")
    assert mig.URL_IS_PROBE_COLUMN in mig.REQUEST_FACTS_V2_COLUMNS
    assert len(mig.REQUEST_FACTS_V2_COLUMNS) == 112

    cf_begin = v2_sql.index("-- CF_MATERIALIZED_BEGIN")
    cf_end = v2_sql.index("-- CF_MATERIALIZED_END")
    col_match = re.search(r"^\s*url_is_probe\s+(.+?),\s*$", v2_sql, re.MULTILINE)
    assert col_match is not None
    assert not (cf_begin < col_match.start() < cf_end)

    col_def = col_match.group(1)
    assert col_def == "UInt8 DEFAULT 0 CODEC(ZSTD(1))"
    assert _extract_probe_needles(mig.URL_IS_PROBE_EXPR_SQL) == NEW_PROBES
    assert mig.URL_IS_PROBE_ADD_COLUMN_SQL == (
        "ALTER TABLE request_facts_v2 ADD COLUMN IF NOT EXISTS url_is_probe UInt8 DEFAULT 0 CODEC(ZSTD(1))"
    )
    assert mig.URL_IS_PROBE_MODIFY_COLUMN_SQL == (
        "ALTER TABLE request_facts_v2 MODIFY COLUMN url_is_probe UInt8 DEFAULT 0 CODEC(ZSTD(1))"
    )
    assert mig.url_is_probe_expr_covers_needles(mig.URL_IS_PROBE_EXPR_SQL)


def test_url_is_probe_expr_covers_needles_handles_formatting_and_rejects_gaps() -> None:
    assert mig.url_is_probe_expr_covers_needles(
        "toUInt8(multiSearchAnyCaseInsensitive(url, ["
        + ", ".join(f"'{p}'" for p in [*NEW_PROBES, "legacy-extra"])
        + "]))"
    )
    assert mig.url_is_probe_expr_covers_needles(
        "CAST(multiSearchAnyCaseInsensitive(url, [" + ", ".join(f"'{p}'" for p in NEW_PROBES) + "]), 'UInt8')"
    )
    assert mig.url_is_probe_expr_covers_needles(
        "CAST(multiSearchAnyCaseInsensitive(url, [" + ", ".join(f"'{p}'" for p in NEW_PROBES) + "]) AS UInt8)"
    )
    assert not mig.url_is_probe_expr_covers_needles(
        "toUInt8(multiSearchAnyCaseInsensitive(url, [" + ", ".join(f"'{p}'" for p in NEW_PROBES[:-1]) + "]))"
    )
    assert not mig.url_is_probe_expr_covers_needles(
        "toUInt8(NOT multiSearchAnyCaseInsensitive(url, [" + ", ".join(f"'{p}'" for p in NEW_PROBES) + "]))"
    )
    assert not mig.url_is_probe_expr_covers_needles(
        "toUInt8(multiSearchAnyCaseInsensitive(referer, [" + ", ".join(f"'{p}'" for p in NEW_PROBES) + "]))"
    )
    assert not mig.url_is_probe_expr_covers_needles("toUInt8(multiSearchAnyCaseInsensitive(url, [admin]))")


@pytest.mark.parametrize("insight_id", ["low_and_slow", "new_probe_urls"])
def test_sql_builder_gates_url_is_probe_to_v2_with_column_ready(insight_id: str) -> None:
    det = sq.DETECTIONS[insight_id]
    for has_col in (False, True):
        v1_sql = sq._base_sql(det, insight_id, table=REQUEST_FACTS_TABLE, has_url_is_probe=has_col)
        assert "url_is_probe" not in v1_sql

    v2_old = sq._base_sql(det, insight_id, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=False)
    assert "url_is_probe" not in v2_old

    v2_new = sq._base_sql(det, insight_id, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True)
    if insight_id == "low_and_slow":
        pre, where = v2_new.split(f"FROM {REQUEST_FACTS_V2_TABLE} PREWHERE ", 1)[1].split(" WHERE (", 1)
        assert "url_is_probe = 1" in pre
        assert sq._PROBE_PREWHERE not in pre
        assert sq._PROBE_PREWHERE in where
    else:
        pre_match = re.search(rf"FROM {REQUEST_FACTS_V2_TABLE} PREWHERE (.*?) WHERE ", v2_new)
        assert pre_match is not None
        assert pre_match.group(1) == "url_is_probe = 1"
        lead_where = v2_new.split(" WHERE ", 1)[1].split("GROUP BY url", 1)[0]
        assert sq._PROBE_PREWHERE in lead_where
        assert "match(url, {probe_regex:String})" in lead_where
        assert lead_where.index(sq._PROBE_PREWHERE) < lead_where.index("match(url, {probe_regex:String})")

    other_sql = sq._base_sql(
        sq.DETECTIONS["error_spikes"], "error_spikes", table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True
    )
    assert "url_is_probe" not in other_sql


def test_chdb_rowbinary_insert_and_url_is_probe_parity() -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    with _isolated_chdb() as db:
        probe_urls = [f"/prefix/{needle.upper()}/x" for needle in NEW_PROBES]
        mixed_urls = [
            "/".join(
                "".join(ch.upper() if i % 2 == 0 else ch.lower() for i, ch in enumerate(needle)) for needle in (n,)
            )
            for n in NEW_PROBES
        ]
        clean_urls = [
            "/",
            "",
            "/index.html",
            "/static/app.js",
            "/products/widget",
            "/\u212aonfig",
            "/\u017fhell",
            "/\u0130dmin",
        ]
        all_urls = probe_urls + mixed_urls + clean_urls
        rows: list[tuple[Any, ...]] = []
        for idx, url in enumerate(all_urls):
            row: dict[str, Any] = {col: None for col in mig.REQUEST_FACTS_V2_COLUMNS}
            row.update(
                {
                    "service_id": _SVC,
                    "event_id": str(uuid4()),
                    "event_timestamp": now - timedelta(minutes=idx + 1),
                    "ingest_timestamp": now,
                    "source_object_key": "k",
                    "source_object_version": "v1",
                    "line_ordinal": idx,
                    "transform_version": "t3",
                    "batch_id": _B_VIS,
                    "country": "US",
                    "client_ip": "198.51.100.1",
                    "url": url,
                    "url_is_probe": mig.is_url_probe(url),
                    "custom_fields": {},
                    "cmcd": {},
                    "capture_v1": 0,
                }
            )
            for col in mig.REQUEST_FACTS_V2_COLUMNS[16:]:
                if col in ("_cf__fla_insight_capture_v1", "_cf__fla_encoding_captured_v1"):
                    row[col] = 0
                elif col in mig._CF_LC_TO_STRING or col in mig._CF_KEEP_STRING or col in mig._CF_KEEP_LC:
                    row[col] = ""
            rows.append(tuple(row[col] for col in mig.REQUEST_FACTS_V2_COLUMNS))

        payload = encode_rowbinary(REQUEST_FACTS_V2_TABLE, mig.REQUEST_FACTS_V2_COLUMNS, rows)
        types = {r["name"]: r["type"] for r in _ChdbClient(db).execute(f"DESCRIBE TABLE {REQUEST_FACTS_V2_TABLE}")}
        assert "url_is_probe" in types and types["url_is_probe"] == "UInt8"
        col_sql = ", ".join(f"`{c}`" if c.startswith("_cf_") else c for c in mig.REQUEST_FACTS_V2_COLUMNS)
        schema_sql = ", ".join(f"`{c}` {types[c]}" for c in mig.REQUEST_FACTS_V2_COLUMNS)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "v2.rb"
            path.write_bytes(payload)
            db.query(
                f"INSERT INTO {REQUEST_FACTS_V2_TABLE} ({col_sql}) "
                f"SELECT {col_sql} FROM file('{path}', 'RowBinary', {_sql_str(schema_sql)})"
            )

        client = _ChdbClient(db)
        assert mig.url_is_probe_column_ready(client)
        got_rows = client.execute(
            f"SELECT url, url_is_probe, {mig.URL_IS_PROBE_EXPR_SQL} AS ch_probe FROM {REQUEST_FACTS_V2_TABLE}"
        )
        got = {r["url"]: int(r["url_is_probe"]) for r in got_rows}
        for r in got_rows:
            assert int(r["url_is_probe"]) == int(r["ch_probe"]), f"CH parity mismatch for {r['url']!r}"
        for url in probe_urls + mixed_urls:
            assert got[url] == 1, f"expected url_is_probe=1 for {url!r}"
        for url in clean_urls:
            assert got[url] == 0, f"expected url_is_probe=0 for {url!r}"


def test_chdb_migration_adds_and_upgrades_materialized_to_default_zero() -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    ts = (now - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S.000")
    with _isolated_chdb(drop_url_is_probe=True) as db:
        client = _ChdbClient(db)
        assert not mig.url_is_probe_column_ready(client)
        assert mig.ensure_url_is_probe_column(client)
        assert not mig.ensure_url_is_probe_column(client)
        assert mig.url_is_probe_column_ready(client)

        class _PendingMutationClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                if "FROM system.mutations" in sql:
                    return [{"pending": 1}]
                return client.execute(sql, params)

        assert not mig.url_is_probe_column_ready(_PendingMutationClient())

    with _isolated_chdb(drop_url_is_probe=True) as db:
        client = _ChdbClient(db)
        db.query(
            f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} ADD COLUMN url_is_probe UInt8 "
            f"MATERIALIZED {mig.URL_IS_PROBE_EXPR_SQL} CODEC(ZSTD(1))"
        )
        db.query(
            f"INSERT INTO {REQUEST_FACTS_V2_TABLE} "
            "(service_id, event_id, event_timestamp, ingest_timestamp, batch_id, country, client_ip, url, `_cf_status`) VALUES "
            f"('{_SVC}', toUUID('{uuid4()}'), toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), "
            f"toUUID('{_B_VIS}'), 'US', toIPv6OrNull('198.51.100.1'), '/ADMIN/login', 200), "
            f"('{_SVC}', toUUID('{uuid4()}'), toDateTime64('{ts}', 3, 'UTC'), toDateTime64('{ts}', 3, 'UTC'), "
            f"toUUID('{_B_VIS}'), 'US', toIPv6OrNull('198.51.100.2'), '/static/app.js', 200)"
        )
        assert mig.url_is_probe_column_ready(client)

        alters: list[str] = []

        class _RecordingClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                if sql.startswith("ALTER "):
                    alters.append(sql)
                return client.execute(sql, params)

        rec = _RecordingClient()
        assert mig.ensure_url_is_probe_column(rec)
        assert alters == [mig.URL_IS_PROBE_MODIFY_COLUMN_SQL]
        assert not mig.ensure_url_is_probe_column(rec)
        assert len(alters) == 1
        assert mig.url_is_probe_column_ready(client)

        col_meta = client.execute(
            "SELECT type, default_kind, default_expression FROM system.columns "
            f"WHERE database = currentDatabase() AND table = '{REQUEST_FACTS_V2_TABLE}' AND name = 'url_is_probe'"
        )[0]
        assert col_meta["type"] == "UInt8"
        assert col_meta["default_kind"] == "DEFAULT"
        assert col_meta["default_expression"] == "0"
        preserved = {
            r["url"]: int(r["url_is_probe"])
            for r in client.execute(f"SELECT url, url_is_probe FROM {REQUEST_FACTS_V2_TABLE}")
        }
        assert preserved == {"/ADMIN/login": 1, "/static/app.js": 0}


def test_chdb_ensure_url_is_probe_rejects_incompatible_existing_column() -> None:
    for col_ddl in ("UInt8 DEFAULT 1", "String DEFAULT ''"):
        with _isolated_chdb(drop_url_is_probe=True) as db:
            db.query(f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} ADD COLUMN url_is_probe {col_ddl}")
            client = _ChdbClient(db)
            assert not mig.url_is_probe_column_ready(client)
            with pytest.raises(ValueError, match="incompatible definition"):
                mig.ensure_url_is_probe_column(client)


def test_chdb_parity_and_explain_for_low_and_slow_and_new_probe_urls() -> None:
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    window_start = now - timedelta(hours=1)
    baseline_start = now - timedelta(hours=5)
    params: dict[str, Any] = {
        "service_id": _SVC,
        "baseline_start": baseline_start,
        "window_start": window_start,
        "window_end": now,
        "window_hours": 1.0,
        "baseline_hours": 4.0,
        "probe_regex": PROBE_REGEX,
    }
    with _isolated_chdb() as db:
        _insert_publications(db, now.strftime("%Y-%m-%d %H:%M:%S.000"))
        rows: list[dict[str, Any]] = []
        # Two slow scanners spanning > 600s with >= 5 hits and >= 3 distinct probe paths (including mixed case).
        for scanner_ip in ("203.0.113.10", "203.0.113.11"):
            for idx, path in enumerate(("/ADMIN/1", "/.env", "/wp-login.php", "/backup/db", "/API-DOCS/v1")):
                ts = (window_start + timedelta(minutes=2 + idx * 4)).strftime("%Y-%m-%d %H:%M:%S.000")
                rows.append({"ts": ts, "batch_id": _B_VIS, "client_ip": scanner_ip, "url": path, "status": 404})
        # Recurring probe present in baseline and window (excluded from new_probe_urls).
        for ts_dt in (baseline_start + timedelta(minutes=15), window_start + timedelta(minutes=10)):
            rows.append(
                {
                    "ts": ts_dt.strftime("%Y-%m-%d %H:%M:%S.000"),
                    "batch_id": _B_VIS,
                    "client_ip": "198.51.100.5",
                    "url": "/config/recurring",
                    "status": 200,
                }
            )
        # Hidden batch and NULL client_ip probe rows must stay excluded.
        for idx, path in enumerate(("/.git/HEAD", "/shell", "/passwd", "/xmlrpc.php", "/actuator/env")):
            ts = (window_start + timedelta(minutes=1 + idx * 5)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append({"ts": ts, "batch_id": _B_HIDDEN, "client_ip": "203.0.113.99", "url": path, "status": 403})
            rows.append({"ts": ts, "batch_id": _B_VIS, "client_ip": None, "url": path, "status": 404})
        # Clean non-probe traffic noise.
        for idx in range(60):
            ts = (window_start + timedelta(seconds=idx * 30)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append({"ts": ts, "batch_id": _B_VIS, "client_ip": "192.0.2.50", "url": f"/page/{idx}", "status": 200})
        _insert_v2_rows(db, rows)

        client = _ChdbClient(db)
        for insight_id in ("low_and_slow", "new_probe_urls"):
            strides = (1, 2) if insight_id == "low_and_slow" else (1,)
            for stride in strides:
                for use_cf in (False, True):
                    sql_old = sq._base_sql(
                        sq.DETECTIONS[insight_id],
                        insight_id,
                        use_cf=use_cf,
                        baseline_hours=4.0,
                        window_hours=1.0,
                        baseline_start=baseline_start,
                        window_start=window_start,
                        window_end=now,
                        row_sample_stride=stride,
                        table=REQUEST_FACTS_V2_TABLE,
                        has_url_is_probe=False,
                    )
                    sql_new = sq._base_sql(
                        sq.DETECTIONS[insight_id],
                        insight_id,
                        use_cf=use_cf,
                        baseline_hours=4.0,
                        window_hours=1.0,
                        baseline_start=baseline_start,
                        window_start=window_start,
                        window_end=now,
                        row_sample_stride=stride,
                        table=REQUEST_FACTS_V2_TABLE,
                        has_url_is_probe=True,
                    )
                    old_rows = _norm_rows(client.execute(sql_old, params))
                    new_rows = _norm_rows(client.execute(sql_new, params))
                    assert new_rows == old_rows, f"parity mismatch for {insight_id} stride={stride} use_cf={use_cf}"
                    if stride == 1:
                        assert new_rows, f"expected non-empty result for {insight_id}"

            explain_sql = sq._base_sql(
                sq.DETECTIONS[insight_id],
                insight_id,
                baseline_hours=4.0,
                window_hours=1.0,
                baseline_start=baseline_start,
                window_start=window_start,
                window_end=now,
                table=REQUEST_FACTS_V2_TABLE,
                has_url_is_probe=True,
            )
            if insight_id == "new_probe_urls":
                sub_match = re.search(r"probe_w_urls AS \((.*)\), base AS", explain_sql, re.DOTALL)
                assert sub_match is not None, explain_sql
                explain_target = sub_match.group(1)
            else:
                explain_target = explain_sql
            bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
            plan = str(db.query(f"EXPLAIN actions=1 {explain_target}", "TabSeparated", params=bound))
            prewhere_lines = [line for line in plan.splitlines() if "Prewhere filter column:" in line]
            assert any("url_is_probe" in line for line in prewhere_lines), plan


def test_chdb_superset_url_is_probe_column_still_filters_removed_needles() -> None:
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    window_start = now - timedelta(hours=1)
    baseline_start = now - timedelta(hours=5)
    params: dict[str, Any] = {
        "service_id": _SVC,
        "baseline_start": baseline_start,
        "window_start": window_start,
        "window_end": now,
        "window_hours": 1.0,
        "baseline_hours": 4.0,
        "probe_regex": PROBE_REGEX,
    }
    with _isolated_chdb(drop_url_is_probe=True) as db:
        _insert_publications(db, now.strftime("%Y-%m-%d %H:%M:%S.000"))
        superset_expr = mig._build_url_is_probe_expr_sql([*NEW_PROBES, "legacy-removed"])
        db.query(
            f"ALTER TABLE {REQUEST_FACTS_V2_TABLE} ADD COLUMN url_is_probe UInt8 MATERIALIZED {superset_expr} CODEC(ZSTD(1))"
        )
        rows = [
            {
                "ts": (window_start + timedelta(minutes=2 + idx * 4)).strftime("%Y-%m-%d %H:%M:%S.000"),
                "batch_id": _B_VIS,
                "client_ip": "203.0.113.42",
                "url": f"/legacy-removed/{idx}",
                "status": 404,
            }
            for idx in range(5)
        ]
        _insert_v2_rows(db, rows, include_url_is_probe=False)
        client = _ChdbClient(db)
        assert mig.url_is_probe_column_ready(client)
        assert client.execute(f"SELECT count() AS n FROM {REQUEST_FACTS_V2_TABLE} WHERE url_is_probe = 1")[0]["n"] == 5

        for insight_id in ("low_and_slow", "new_probe_urls"):
            sql = sq._base_sql(
                sq.DETECTIONS[insight_id],
                insight_id,
                baseline_hours=4.0,
                window_hours=1.0,
                baseline_start=baseline_start,
                window_start=window_start,
                window_end=now,
                table=REQUEST_FACTS_V2_TABLE,
                has_url_is_probe=True,
            )
            assert client.execute(sql, params) == []


def test_rollup_base_sql_and_evaluator_cache_gate_url_is_probe(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights import evaluator, rollup

    v1_sql = rollup.rollup_base_sql(
        sq.DETECTIONS["new_probe_urls"],
        "new_probe_urls",
        "url_status",
        table=REQUEST_FACTS_TABLE,
        has_url_is_probe=True,
    )
    assert "url_is_probe" not in v1_sql

    v2_old = rollup.rollup_base_sql(
        sq.DETECTIONS["new_probe_urls"],
        "new_probe_urls",
        "url_status",
        table=REQUEST_FACTS_V2_TABLE,
        has_url_is_probe=False,
    )
    assert "url_is_probe" not in v2_old

    v2_new = rollup.rollup_base_sql(
        sq.DETECTIONS["new_probe_urls"],
        "new_probe_urls",
        "url_status",
        table=REQUEST_FACTS_V2_TABLE,
        has_url_is_probe=True,
    )
    pre_match = re.search(rf"FROM {REQUEST_FACTS_V2_TABLE} PREWHERE (.*?) WHERE ", v2_new)
    assert pre_match is not None
    assert pre_match.group(1) == "url_is_probe = 1"
    lead_where = v2_new.split(" WHERE ", 1)[1].split("GROUP BY url", 1)[0]
    assert sq._PROBE_PREWHERE in lead_where
    assert "match(url, {probe_regex:String})" in lead_where

    evaluator._URL_IS_PROBE_READY_CACHE.clear()
    try:
        calls = 0

        class _FakeTransport:
            pass

        class _FakeHttp:
            _transport = _FakeTransport()

        class _FakeRealClient:
            _http = _FakeHttp()

        fake_real = _FakeRealClient()

        def _fake_ready(_client: Any, *, table: str) -> bool:
            nonlocal calls
            calls += 1
            assert table == REQUEST_FACTS_V2_TABLE
            return True

        monkeypatch.setattr(evaluator, "url_is_probe_column_ready", _fake_ready)
        assert not evaluator._has_url_is_probe(object(), table=REQUEST_FACTS_V2_TABLE)
        assert not evaluator._has_url_is_probe(fake_real, table=REQUEST_FACTS_TABLE)
        assert calls == 0

        assert evaluator._has_url_is_probe(fake_real, table=REQUEST_FACTS_V2_TABLE)
        assert evaluator._has_url_is_probe(fake_real, table=REQUEST_FACTS_V2_TABLE)
        assert calls == 1

        evaluator._URL_IS_PROBE_READY_CACHE.clear()

        def _boom(_client: Any, *, table: str) -> bool:
            raise RuntimeError("ch down")

        monkeypatch.setattr(evaluator, "url_is_probe_column_ready", _boom)
        assert not evaluator._has_url_is_probe(fake_real, table=REQUEST_FACTS_V2_TABLE)
        assert not evaluator._has_url_is_probe(fake_real, table=REQUEST_FACTS_V2_TABLE)
    finally:
        evaluator._URL_IS_PROBE_READY_CACHE.clear()


def test_new_probe_urls_prior_sql_gates_url_is_probe_and_evaluator_passes_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    now = datetime(2026, 12, 27, 14, 0, tzinfo=UTC)
    window_start = now - timedelta(hours=1)
    baseline_start = window_start - timedelta(hours=4)
    cand_sql = "('/ADMIN/1', '/config/recurring', '/.env')"

    v1_sql = sq.new_probe_urls_prior_sql(cand_sql, table=REQUEST_FACTS_TABLE, has_url_is_probe=True)
    assert "url_is_probe" not in v1_sql

    v2_off = sq.new_probe_urls_prior_sql(cand_sql, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=False)
    assert "url_is_probe" not in v2_off

    v2_on = sq.new_probe_urls_prior_sql(cand_sql, table=REQUEST_FACTS_V2_TABLE, has_url_is_probe=True)
    assert " AND url_is_probe = 1 AND url IN " in v2_on

    params = {
        "service_id": _SVC,
        "baseline_start": baseline_start,
        "window_start": window_start,
        "window_end": now,
    }
    with _isolated_chdb() as db:
        _insert_publications(db, now.strftime("%Y-%m-%d %H:%M:%S.000"))
        _insert_v2_rows(
            db,
            [
                {
                    "ts": (window_start - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S.000"),
                    "batch_id": _B_VIS,
                    "client_ip": "198.51.100.5",
                    "url": "/config/recurring",
                    "status": 200,
                },
                {
                    "ts": (window_start - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S.000"),
                    "batch_id": _B_VIS,
                    "client_ip": "198.51.100.6",
                    "url": "/ADMIN/1",
                    "status": 404,
                },
                {
                    "ts": (window_start - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S.000"),
                    "batch_id": _B_HIDDEN,
                    "client_ip": "198.51.100.7",
                    "url": "/.env",
                    "status": 403,
                },
                {
                    "ts": (window_start - timedelta(minutes=30)).strftime("%Y-%m-%d %H:%M:%S.000"),
                    "batch_id": _B_VIS,
                    "client_ip": "198.51.100.8",
                    "url": "/clean/path",
                    "status": 200,
                },
            ],
        )
        client = _ChdbClient(db)
        raw_old = client.execute(v2_off, params)
        raw_new = client.execute(v2_on, params)
        assert _norm_rows(raw_new) == _norm_rows(raw_old)
        assert {r["url"] for r in raw_new} == {"/ADMIN/1", "/config/recurring"}

    from types import SimpleNamespace

    from backend.high_scale.capture import insight_capture_mask
    from backend.high_scale.insights import evaluator

    fields = frozenset({"timestamp", "url", "status"})
    mask = insight_capture_mask(fields)
    captured: list[str] = []

    class _FakeEvalClient:
        def execute(self, sql: str, _params: Any = None, **_kwargs: Any) -> list[dict[str, Any]]:
            captured.append(sql)
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": baseline_start - timedelta(hours=1),
                        "window_total": 100,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": 0xFFFFFFFF,
                        "window_captured": 0xFFFFFFFF,
                        "insight_mask": mask,
                        "window_mask": mask,
                        "hours": [],
                        "hour_rows": [],
                        "hour_checksums": [],
                    }
                ]
            if "/* insight:new_probe_urls_window */" in sql:
                return [{"url": "/.env"}]
            if "/* insight:new_probe_urls_prior */" in sql:
                return [{"url": "/.env"}]
            return []

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(evaluator, "_has_url_is_probe", lambda _c, *, table: table == REQUEST_FACTS_V2_TABLE)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    svc = SimpleNamespace(
        service_id=f"{_SVC}-eval-probe-prior",
        client=_FakeEvalClient(),
        cursor_secret=b"hs-r32-secret-32-bytes-long!!",
        request_watermark=lambda: now,
    )
    evaluator._evaluate(svc, 4.0, 1.0, None, now.isoformat(), False, "", {}, fields)  # type: ignore[arg-type]
    prior_sqls = [q for q in captured if "/* insight:new_probe_urls_prior */" in q]
    assert prior_sqls and all(" AND url_is_probe = 1 AND url IN " in q for q in prior_sqls)
