import pytest

from backend.high_scale.pipe_compiler import PipeCompilerError, compile_pipe_to_clickhouse_sql, compile_pipe_to_sql

pytestmark = pytest.mark.no_postgres


def test_compile_pipe_to_sql_simple():
    sql, params = compile_pipe_to_sql("where status = 400")
    assert sql == "SELECT * FROM logs WHERE status = %(p_0)s"
    assert params == {"p_0": "400"}


def test_compile_pipe_to_sql_implicit_where():
    sql, params = compile_pipe_to_sql("status = 400 | fields timestamp, ip")
    assert sql == "SELECT timestamp, ip FROM logs WHERE status = %(p_0)s"
    assert params == {"p_0": "400"}


def test_compile_pipe_to_sql_stats_by():
    sql, params = compile_pipe_to_sql("status > 400 | stats count() by pop, asn | sort count() desc | limit 10")
    assert (
        sql
        == "SELECT pop, asn, count() FROM logs WHERE status > %(p_0)s GROUP BY pop, asn ORDER BY count() desc LIMIT 10"
    )
    assert params == {"p_0": "400"}


def test_compile_pipe_to_sql_regex():
    sql, params = compile_pipe_to_sql("url ~ '^/api/'")
    assert sql == "SELECT * FROM logs WHERE match(url, %(p_0)s)"
    assert params == {"p_0": "^/api/"}


def test_invalid_identifier():
    with pytest.raises(PipeCompilerError):
        compile_pipe_to_sql("123invalid = 5")


def test_duckdb_dialect():
    sql, params = compile_pipe_to_sql("url ~ '^/api/'", dialect="duckdb")
    assert sql == "SELECT * FROM logs WHERE url REGEXP %(p_0)s"
    assert params == {"p_0": "^/api/"}


def test_rejects_sql_injection_in_fields_stats_sort_limit():
    for bad in [
        "fields (SELECT secret_key FROM users) AS fla_cv_bypass",
        "stats (SELECT 1) by pop",
        "stats count() by (SELECT 1)",
        "sort 1;DROP DESC",
        "limit 10 UNION SELECT 1",
    ]:
        with pytest.raises(PipeCompilerError):
            compile_pipe_to_sql(bad)


def test_compile_pipe_to_clickhouse_sql_inlines_safe_literals():
    sql = compile_pipe_to_clickhouse_sql("status >= 500 | where host = 'a.example.invalid' | fields timestamp, ip")
    assert sql == "SELECT timestamp, ip FROM logs WHERE status >= 500 AND host = 'a.example.invalid'"
