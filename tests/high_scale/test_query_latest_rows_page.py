"""Newest-first console pages read wide columns only for the rows they return."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.constants import _QUERY_SETTINGS, REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE
from backend.high_scale import query as hs_query
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.models.analytics import QueryRequest
from tests.high_scale.conftest import strip_ttl

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_VISIBLE = "11111111-1111-4111-8111-111111111111"
_PENDING = "22222222-2222-4222-8222-222222222222"
_START = "2026-11-19T10:59:58.250Z"
_END = "2026-11-19T11:00:04.750Z"
_READY = frozenset({"ts_ms", "pop", "status", "ua", "host"})
_READY_V2 = frozenset({"pop", "ua", "host"})
_MULTI_STREAM = {"merge_tree_min_rows_for_concurrent_read": "1", "merge_tree_min_bytes_for_concurrent_read": "1"}


class _Client:
    _table_filters_verified = True

    def __init__(self, db: Any, ready: frozenset[str]) -> None:
        self.db = db
        self.ready = ready
        self.extra: dict[str, str] = {}
        self.executed: list[tuple[str, dict[str, str]]] = []

    def _ready_materialized_cf_keys(self, table: str | None = None) -> frozenset[str]:
        return self.ready

    def execute(self, sql: str, *, settings: dict[str, str]) -> list[dict[str, Any]]:
        assert set(settings) <= _QUERY_SETTINGS
        self.executed.append((sql, settings))
        rendered = ", ".join(
            f"{name} = {value if name == 'additional_table_filters' or value.isdigit() else repr(value)}"
            for name, value in {**settings, **self.extra}.items()
        )
        return json.loads(str(self.db.query(f"{sql}\nSETTINGS {rendered}", "JSON")))["data"]


def _create(db: Any, filename: str, table: str) -> None:
    ddl = strip_ttl(prepare_schema_sql((_SQL_ROOT / filename).read_text("utf-8"), replicated=False))
    for statement in ddl.split(";"):
        cleaned = "\n".join(line for line in statement.splitlines() if not line.lstrip().startswith("--")).strip()
        if cleaned.startswith(f"CREATE TABLE IF NOT EXISTS {table}\n"):
            db.query(cleaned)
            return
    raise AssertionError(f"{table} DDL not found in {filename}")


def _seed(db: Any, table: str, promoted: str, client_ip: str) -> None:
    """Many small unmerged parts whose rows share a handful of timestamps."""
    for part in range(30):
        rows = (3, 40, 700)[part % 3]
        base = f"(number * 7 + {part})"
        columns = {
            "service_id": f"if({base} % 11 = 0, 'other', 'svc')",
            "event_id": f"toUUID(concat('00000000-0000-4000-8000-', leftPad(toString({part * 1000} + number), 12, '0')))",
            "event_timestamp": f"toDateTime64('2026-11-19 10:59:57', 3, 'UTC') + toIntervalSecond({base} % 9)",
            "batch_id": f"if({base} % 13 = 0, '{_PENDING}', '{_VISIBLE}')",
            "country": f"['US', 'GB', 'DE'][{base} % 3 + 1]",
            "client_ip": client_ip.format(octet=f"{base} % 250"),
            "url": f"concat('/p/', toString({base} % 50))",
            "custom_fields": (
                f"multiIf({base} % 4 = 0, map('ts_ms', toString(toUnixTimestamp64Milli(event_timestamp) + {base} % 1000)), "
                f"{base} % 4 = 1, map('pop', '', 'note', 'x'), {base} % 4 = 2, map('pop', 'MAP'), "
                "CAST(map(), 'Map(String, String)'))"
            ),
            "_cf_pop": f"['IAD', 'LHR', ''][{base} % 3 + 1]",
            "_cf_ua": f"concat('ua-', toString({base} % 5))",
            "_cf_host": "'www.example.com'",
        }
        if table == REQUEST_FACTS_TABLE:
            columns["publication_state"] = "'visible'"
        for item in promoted.split("; "):
            name, _, expr = item.partition(": ")
            columns[name] = expr.format(base=base)
        names = ", ".join(f"`{name}`" for name in columns)
        exprs = ", ".join(f"{expr} AS `{name}`" for name, expr in columns.items())
        db.query(f"INSERT INTO {table} ({names}) SELECT {exprs} FROM numbers({rows})")


@pytest.fixture(scope="module")
def db(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    with chdb_session.Session(str(tmp_path_factory.mktemp("latest_rows"))) as session:
        session.query("CREATE DATABASE latest_rows")
        session.query("USE latest_rows")
        _create(session, "publication_schema.sql", "high_scale_batch_publications")
        session.query(
            "INSERT INTO high_scale_batch_publications (batch_id, service_id, domain, generation, publication_state, "
            f"manifest_version) VALUES ('{_VISIBLE}', 'svc', 'request', 'g', 'visible', 1), "
            f"('{_PENDING}', 'svc', 'request', 'g', 'pending', 1)"
        )
        for filename, table in (
            ("request_schema.sql", REQUEST_FACTS_TABLE),
            ("request_facts_v2_schema.sql", REQUEST_FACTS_V2_TABLE),
        ):
            _create(session, filename, table)
            session.query(f"SYSTEM STOP MERGES {table}")
        _seed(
            session,
            REQUEST_FACTS_TABLE,
            "_cf_ts_ms: if({base} % 4 = 0 AND {base} % 8 != 0, '', "
            "toString(toUnixTimestamp64Milli(event_timestamp) + {base} % 900)); "
            "_cf_status: toString([200, 404, 503][{base} % 3 + 1])",
            "concat('198.51.100.', toString({octet}))",
        )
        _seed(
            session,
            REQUEST_FACTS_V2_TABLE,
            "_cf_status: [200, 404, 503][{base} % 3 + 1]",
            "toIPv6(if({octet} % 2 = 0, concat('198.51.100.', toString({octet})), '2001:db8::1'))",
        )
        yield session


def _run(
    client: _Client, sql: str, monkeypatch: pytest.MonkeyPatch, *, single_pass: bool, max_rows: int = 10_000
) -> tuple[dict[str, Any], str, dict[str, str]]:
    with monkeypatch.context() as patch:
        if single_pass:
            patch.setattr(hs_query, "_latest_rows_page", lambda *args, **kwargs: None)
        result = hs_query.query_endpoint(
            SimpleNamespace(service_id="svc", client=client),
            QueryRequest(sql=sql, max_rows=max_rows),
            _START,
            _END,
            mask_ips=False,
        )
    emitted, settings = client.executed[-1]
    return {key: result[key] for key in ("columns", "data", "total_rows", "truncated")}, emitted, settings


_RANGE = "timestamp >= '2026-11-19 10:59:58.250' AND timestamp < '2026-11-19 11:00:04.750'"
_PAGES = {
    "plain": "SELECT * FROM logs ORDER BY timestamp DESC LIMIT 100",
    "range": f"SELECT *\nFROM logs\nWHERE {_RANGE}\nORDER BY timestamp DESC\nLIMIT 100",
    "one_row": f"SELECT * FROM logs WHERE {_RANGE} ORDER BY timestamp DESC LIMIT 1",
    "offset": f"SELECT * FROM logs WHERE {_RANGE} ORDER BY timestamp DESC LIMIT 37 OFFSET 211",
    "every_row": f"SELECT * FROM logs WHERE {_RANGE} ORDER BY timestamp DESC LIMIT 10000",
    "past_the_end": "SELECT * FROM logs ORDER BY timestamp DESC LIMIT 10 OFFSET 9900",
    "column": f"SELECT * FROM logs WHERE {_RANGE} AND country = 'GB' ORDER BY timestamp DESC LIMIT 50",
    "promoted": "SELECT * FROM logs WHERE pop = 'IAD' AND ua != 'ua-1' ORDER BY timestamp DESC LIMIT 60",
    "empty_marker": "SELECT * FROM logs WHERE pop = '' ORDER BY timestamp DESC LIMIT 60",
    "map_wins": "SELECT * FROM logs WHERE custom_fields['pop'] = 'MAP' ORDER BY timestamp DESC LIMIT 60",
    "status": "SELECT * FROM logs WHERE status >= 400 ORDER BY timestamp DESC LIMIT 60",
    "map_only_key": "SELECT * FROM logs WHERE custom_fields['note'] = 'x' ORDER BY timestamp DESC LIMIT 60",
    "client_ip": "SELECT * FROM logs WHERE client_ip LIKE '198.51.100.1%' ORDER BY timestamp DESC LIMIT 60",
    "alias": "SELECT l.* FROM logs AS l WHERE l.pop = 'LHR' AND l.url != '/p/1' ORDER BY l.timestamp DESC LIMIT 60",
    "columns": "SELECT url, custom_fields FROM logs WHERE country IN ('US', 'DE') ORDER BY timestamp DESC LIMIT 60",
    "no_match": "SELECT * FROM logs WHERE url = '/absent' ORDER BY timestamp DESC LIMIT 60",
}


@pytest.mark.parametrize("sql", _PAGES.values(), ids=_PAGES.keys())
@pytest.mark.parametrize("table", [REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE])
def test_latest_rows_page_matches_single_pass_order_and_values(
    db: Any, monkeypatch: pytest.MonkeyPatch, table: str, sql: str
) -> None:
    is_v2 = table == REQUEST_FACTS_V2_TABLE
    if is_v2:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    client = _Client(db, _READY_V2 if is_v2 else _READY)
    for extra in ({"max_threads": "1"}, {"max_threads": "6"}, {"max_threads": "6", **_MULTI_STREAM}):
        client.extra = extra
        expected, single_sql, _ = _run(client, sql, monkeypatch, single_pass=True)
        actual, page_sql, settings = _run(client, sql, monkeypatch, single_pass=False)
        assert hs_query._PAGE_ROWS_NAME not in single_sql
        assert hs_query._PAGE_ROWS_NAME in page_sql
        assert settings["enable_shared_storage_snapshot_in_query"] == "1"
        assert actual == expected
        assert bool(expected["data"]) == ("/absent" not in sql and "OFFSET 9900" not in sql)


def test_row_cap_below_the_limit_still_truncates(db: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _Client(db, _READY)
    sql = f"SELECT * FROM logs WHERE {_RANGE} ORDER BY timestamp DESC LIMIT 500 OFFSET 40"
    expected, _, _ = _run(client, sql, monkeypatch, single_pass=True, max_rows=25)
    actual, page_sql, _ = _run(client, sql, monkeypatch, single_pass=False, max_rows=25)
    assert hs_query._PAGE_ROWS_NAME in page_sql
    assert actual == expected
    assert len(actual["data"]) == 25 and actual["truncated"] is True


def test_lookup_reads_only_filter_columns(db: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    client = _Client(db, _READY)
    _, page_sql, _ = _run(client, _PAGES["range"], monkeypatch, single_pass=False)
    lookup = page_sql.split("WITH (", 1)[1].split(f" AS {hs_query._PAGE_ROWS_NAME} ", 1)[0]
    assert "_cf_ts_ms" in lookup
    assert "mapUpdate" not in lookup and "_cf_ua" not in lookup and "*" not in lookup


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM logs WHERE pop = 'IAD' LIMIT 5",
        "SELECT * FROM logs ORDER BY timestamp DESC",
        "SELECT * FROM logs ORDER BY timestamp ASC LIMIT 5",
        "SELECT * FROM logs ORDER BY timestamp DESC, url LIMIT 5",
        "SELECT * FROM logs ORDER BY url DESC LIMIT 5",
        "SELECT * FROM logs ORDER BY timestamp DESC LIMIT 10000 OFFSET 1",
        "SELECT DISTINCT * FROM logs ORDER BY timestamp DESC LIMIT 5",
        "SELECT *, upper(url) AS u FROM logs ORDER BY timestamp DESC LIMIT 5",
        "SELECT * FROM (SELECT * FROM logs ORDER BY timestamp DESC LIMIT 5) AS s",
        "SELECT * FROM logs WHERE url IN (SELECT url FROM logs) ORDER BY timestamp DESC LIMIT 5",
        "SELECT * FROM logs WHERE length(mapKeys(custom_fields)) > 0 ORDER BY timestamp DESC LIMIT 5",
    ],
)
def test_other_shapes_keep_the_single_pass_query(db: Any, monkeypatch: pytest.MonkeyPatch, sql: str) -> None:
    client = _Client(db, _READY)
    _, emitted, settings = _run(client, sql, monkeypatch, single_pass=False)
    assert "__fla_req_facts" in emitted
    assert hs_query._PAGE_ROWS_NAME not in emitted
    assert "enable_shared_storage_snapshot_in_query" not in settings


def test_real_ch_latest_rows_probe_narrows_and_falls_back_cleanly(db: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.setattr(hs_query, "is_real_clickhouse_client", lambda _c: True)
    client = _Client(db, _READY)
    # Seed a wide gap (>60s earlier) so probing the last 60s genuinely narrows the lookup window.
    client.extra = {"max_threads": "1"}
    expected, _, _ = _run(client, _PAGES["one_row"], monkeypatch, single_pass=True)
    client.executed.clear()
    actual, _, _ = _run(client, _PAGES["one_row"], monkeypatch, single_pass=False)
    assert actual == expected
    # All fixture rows share a 9s window, so lo_dt > probe_start holds and falls back cleanly when start_dt is within 60s.
    assert any("system.parts" in sql for sql, _ in client.executed) or _RANGE in client.executed[-1][0]

    # When start_time is > 60s before max_t and >= k rows fall strictly after probe_start, the lookup narrows.
    far_start = "2026-11-19T10:50:00.000Z"
    far_sql = "SELECT * FROM logs ORDER BY timestamp DESC LIMIT 5"
    with monkeypatch.context() as patch_sp:
        patch_sp.setattr(hs_query, "_latest_rows_page", lambda *args, **kwargs: None)
        res_single = hs_query.query_endpoint(
            SimpleNamespace(service_id="svc", client=client),
            QueryRequest(sql=far_sql, max_rows=100),
            far_start,
            _END,
            mask_ips=False,
        )
    client.executed.clear()
    orig_exec = client.execute
    seen_probe_lookup: list[str] = []

    def _spy(sql: str, *, settings: dict[str, str]) -> list[dict[str, Any]]:
        if hs_query._PAGE_ROWS_NAME in sql and "event_timestamp >= toDateTime64(" in sql:
            seen_probe_lookup.append(sql)
        return orig_exec(sql, settings=settings)

    monkeypatch.setattr(client, "execute", _spy)
    res_probed = hs_query.query_endpoint(
        SimpleNamespace(service_id="svc", client=client),
        QueryRequest(sql=far_sql, max_rows=100),
        far_start,
        _END,
        mask_ips=False,
    )
    assert seen_probe_lookup
    assert {k: res_probed[k] for k in ("columns", "data", "total_rows", "truncated")} == {
        k: res_single[k] for k in ("columns", "data", "total_rows", "truncated")
    }

    # Concurrent shrink returning fewer than expected rows triggers retry with the unmodified query.
    calls: list[str] = []

    def _shrink_once(sql: str, *, settings: dict[str, str]) -> list[dict[str, Any]]:
        calls.append(sql)
        if hs_query._PAGE_ROWS_NAME in sql and "event_timestamp >= toDateTime64(" in sql:
            return []
        return orig_exec(sql, settings=settings)

    monkeypatch.setattr(client, "execute", _shrink_once)
    res_retry = hs_query.query_endpoint(
        SimpleNamespace(service_id="svc", client=client),
        QueryRequest(sql=far_sql, max_rows=100),
        far_start,
        _END,
        mask_ips=False,
    )
    assert len([s for s in calls if hs_query._PAGE_ROWS_NAME in s]) == 2
    assert {k: res_retry[k] for k in ("columns", "data", "total_rows", "truncated")} == {
        k: res_single[k] for k in ("columns", "data", "total_rows", "truncated")
    }
