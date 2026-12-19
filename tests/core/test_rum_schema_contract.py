import json
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.no_postgres

ROOT = Path(__file__).parents[2]


def _contract() -> dict:
    return json.loads((ROOT / "catalog_data/rum_schema.json").read_text())


def _sql_columns(table_name: str) -> list[dict[str, str]]:
    sql = (ROOT / "backend/high_scale/sql/rum_schema.sql").read_text()
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {table_name}\s*\((.*?)\)\s*ENGINE", sql, re.S)
    assert match
    columns = []
    for raw_line in match.group(1).splitlines():
        line = raw_line.strip().rstrip(",")
        if not line or line.startswith("INDEX "):
            continue
        column = re.match(r"([a-z_][a-z0-9_]*)\s+(.+)$", line)
        assert column, line
        columns.append({"name": column.group(1), "type": column.group(2)})
    return columns


def _duckdb_columns(const_name: str) -> dict[str, str]:
    source = (ROOT / "frontend/lib/generated/rumSchema.generated.ts").read_text()
    match = re.search(rf"export const {const_name}:[^=]*= \{{(.*?)\n\}};", source, re.S)
    assert match
    return dict(re.findall(r'^\s*([A-Za-z0-9_]+): "([A-Z]+)"', match.group(1), re.M))


@pytest.mark.parametrize(
    ("dataset", "constant"),
    [("client_vitals", "RUM_VITALS_COLUMNS"), ("client_errors", "RUM_ERRORS_COLUMNS")],
)
def test_generated_duckdb_maps_match_canonical_rum_schema(dataset: str, constant: str) -> None:
    assert _contract()["tables"][dataset]["duckdb_columns"] == _duckdb_columns(constant)


@pytest.mark.parametrize(
    ("dataset", "table"),
    [("client_vitals", "rum_vitals_facts"), ("client_errors", "rum_error_facts")],
)
def test_canonical_rum_schema_matches_clickhouse_storage(dataset: str, table: str) -> None:
    assert _contract()["tables"][dataset]["high_scale_columns"] == _sql_columns(table)


def test_canonical_rum_schema_has_distinct_ingest_and_query_contracts() -> None:
    for table in _contract()["tables"].values():
        assert table["duckdb_columns"]
        assert table["ingest_columns"]
        assert len({column["name"] for column in table["ingest_columns"]}) == len(table["ingest_columns"])
